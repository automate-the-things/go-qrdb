// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package credentials

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// pathHookStore lets a test fail or intercept single store calls: onGet
// runs before every Get, onWrite before every write. A non-nil error from
// either is returned in place of the call; onBatch, when set, decides a
// PutAllIfAllUnchanged batch instead of the wrapped store.
type pathHookStore struct {
	Store
	onGet   func(key string) error
	onWrite func() error
	onBatch func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error)
}

func (h *pathHookStore) Get(ctx context.Context, key string) ([]byte, error) {
	if h.onGet != nil {
		if err := h.onGet(key); err != nil {
			return nil, err
		}
	}
	return h.Store.Get(ctx, key)
}

func (h *pathHookStore) write() error {
	if h.onWrite != nil {
		return h.onWrite()
	}
	return nil
}

func (h *pathHookStore) Put(ctx context.Context, key string, value []byte) error {
	if err := h.write(); err != nil {
		return err
	}
	return h.Store.Put(ctx, key, value)
}

func (h *pathHookStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := h.write(); err != nil {
		return false, err
	}
	return h.Store.PutIfAbsent(ctx, key, value)
}

func (h *pathHookStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := h.write(); err != nil {
		return false, err
	}
	return h.Store.CompareAndSwap(ctx, key, expected, next)
}

func (h *pathHookStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := h.write(); err != nil {
		return false, err
	}
	if h.onBatch != nil {
		return h.onBatch(ctx, guards, writes)
	}
	return h.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

func hasDelete(writes []kvstore.KV) bool {
	for _, w := range writes {
		if w.Delete {
			return true
		}
	}
	return false
}

// storeKeys lists st's credential records. The key-wrap key records
// (KeyringKeyPrefix) are left out: a sealed store writes them on its first
// write and keeps them, so a withdrawn or refused move leaves them behind
// while it leaves no credential record.
func storeKeys(t *testing.T, st Store) []string {
	t.Helper()
	keys, err := st.List(context.Background(), "")
	require.NoError(t, err)
	return slices.DeleteFunc(keys, func(k string) bool { return strings.HasPrefix(k, KeyringKeyPrefix) })
}

func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestMoveCredential_RefusesInvalidRequests(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	remoteStore := memStore(t)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)

	require.ErrorIs(t, local.MoveCredential(ctx, " ", remote), ErrEmptyCredentialName)

	err := local.MoveCredential(ctx, "c", nil)
	require.ErrorIs(t, err, ErrInvalidBackend)
	assert.Contains(t, err.Error(), "no move target")

	manual := newManualService(t)
	err = local.MoveCredential(ctx, "c", manual)
	require.ErrorIs(t, err, ErrInvalidBackend, "a manual target is refused")
	assert.Contains(t, err.Error(), "barrier strategy on both sides")
	require.ErrorIs(t, manual.MoveCredential(ctx, "c", remote), ErrInvalidBackend, "a manual source is refused")

	err = local.MoveCredential(ctx, "c", local)
	require.ErrorIs(t, err, ErrInvalidBackend)
	assert.Contains(t, err.Error(), "the move target is the source backend")

	require.ErrorIs(t, local.MoveCredential(ctx, "absent", remote), ErrCredentialNotFound)
	assert.Empty(t, storeKeys(t, remoteStore), "a refused move writes nothing to the target")
	assert.Zero(t, countAction(al, "move"))
}

func TestMoveCredential_AdmissionRefusedOnEitherSide(t *testing.T) {
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	remote := newMoveService(t, memStore(t), &remoteDescriptor, al)
	seedMoved(t, local, "c")

	// A held store (re)binding makes admission wait; a cancelled caller
	// gets its context error and the move does not start.
	local.admitMu.Lock()
	require.ErrorIs(t, local.MoveCredential(cancelledContext(), "c", remote), context.Canceled)
	local.admitMu.Unlock()

	remote.admitMu.Lock()
	require.ErrorIs(t, local.MoveCredential(cancelledContext(), "c", remote), context.Canceled)
	remote.admitMu.Unlock()

	_, got := readValue(t, local, "c", 0)
	assert.Equal(t, "v2", got, "the source keeps the credential")
	assert.Zero(t, countAction(al, "move"))
}

func TestMoveCredential_SourceReadFailures(t *testing.T) {
	const name = "c"
	for _, tc := range []struct {
		desc   string
		failOn string
		wantOp string
	}{
		{"meta", metaKey(name), ""},
		{"current value", credentialPrefix + name, "move credential: read current"},
		{"retained version", versionKey(name, 1), "move credential: read version 1"},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			ctx := context.Background()
			al := &fakeAuditLogger{}
			src := &pathHookStore{Store: memStore(t)}
			remoteStore := memStore(t)
			local := newMoveService(t, src, nil, al)
			remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
			seedMoved(t, local, name)

			src.onGet = func(key string) error {
				if key == tc.failOn {
					return errMoveFault
				}
				return nil
			}
			err := local.MoveCredential(ctx, name, remote)
			require.ErrorIs(t, err, errMoveFault)
			if tc.wantOp != "" {
				var opErr *OperationError
				require.ErrorAs(t, err, &opErr)
				assert.Equal(t, tc.wantOp, opErr.Op)
			}
			src.onGet = nil

			assert.Empty(t, storeKeys(t, remoteStore), "a failed read writes nothing to the target")
			_, got := readValue(t, local, name, 0)
			assert.Equal(t, "v2", got)
			assert.Zero(t, countAction(al, "move"))
		})
	}
}

func TestMoveCredential_SkipsAVersionAlreadyReaped(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	localStore, remoteStore := memStore(t), memStore(t)
	local := newMoveService(t, localStore, nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "c"
	seedMoved(t, local, name)
	require.NoError(t, localStore.Delete(ctx, versionKey(name, 1)))

	require.NoError(t, local.MoveCredential(ctx, name, remote))
	keys := storeKeys(t, remoteStore)
	assert.Contains(t, keys, credentialPrefix+name)
	assert.NotContains(t, keys, versionKey(name, 1), "a version gone from the source is not carried")
	_, got := readValue(t, remote, name, 0)
	assert.Equal(t, "v2", got)
	ev, ok := al.findByAction("move")
	require.True(t, ok)
	assert.Equal(t, 1, ev.Attributes["versions"], "only the current version moved")
}

func TestMoveCredential_RefusesARotationInFlight(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	localStore, remoteStore := memStore(t), memStore(t)
	local := newMoveService(t, localStore, nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "c"
	seedMoved(t, local, name)

	raw, err := localStore.Get(ctx, metaKey(name))
	require.NoError(t, err)
	var meta credentialMeta
	require.NoError(t, json.Unmarshal(raw, &meta))
	meta.RotationOp = "pending-op"
	raw, err = json.Marshal(&meta)
	require.NoError(t, err)
	require.NoError(t, localStore.Put(ctx, metaKey(name), raw))

	err = local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, ErrRotationMetaContended)
	assert.Empty(t, storeKeys(t, remoteStore))
	_, got := readValue(t, local, name, 0)
	assert.Equal(t, "v2", got)
}

func TestMoveCredential_TargetStoreFaultLeavesSourceIntact(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	localStore := memStore(t)
	dst := &pathHookStore{Store: memStore(t)}
	local := newMoveService(t, localStore, nil, al)
	remote := newMoveService(t, dst, &remoteDescriptor, al)
	const name = "c"
	seedMoved(t, local, name)
	before := storeKeys(t, localStore)

	dst.onBatch = func(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) { return false, errMoveFault }
	err := local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, errMoveFault)
	var opErr *OperationError
	require.ErrorAs(t, err, &opErr)
	assert.Equal(t, "move credential: write target", opErr.Op)
	assert.ElementsMatch(t, before, storeKeys(t, localStore))
	assert.Empty(t, storeKeys(t, dst))
}

func TestMoveCredential_SourceChangedDuringMoveWithdrawsTarget(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	localStore := memStore(t)
	dst := &pathHookStore{Store: memStore(t)}
	local := newMoveService(t, localStore, nil, al)
	remote := newMoveService(t, dst, &remoteDescriptor, al)
	const name = "c"
	seedMoved(t, local, name)

	// Another writer replaces the source value after the target copy is
	// written: the source delete must refuse, and the copy is withdrawn.
	dst.onBatch = func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
		applied, err := dst.Store.PutAllIfAllUnchanged(ctx, guards, writes)
		if !hasDelete(writes) {
			require.NoError(t, localStore.Put(ctx, credentialPrefix+name, []byte("v3")))
		}
		return applied, err
	}
	err := local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, ErrMoveSourceChanged)
	assert.Empty(t, storeKeys(t, dst), "the target copy is withdrawn")
	_, got := readValue(t, local, name, 0)
	assert.Equal(t, "v3", got, "the concurrent write survives")
	assert.Zero(t, countAction(al, "move"))
}

func TestMoveCredential_WithdrawFailureReportsBothErrors(t *testing.T) {
	errWithdraw := errors.New("withdraw fault")
	for _, tc := range []struct {
		desc      string
		batch     func() (bool, error)
		wantCause error
	}{
		{"withdraw write fails", func() (bool, error) { return false, errWithdraw }, errWithdraw},
		{"target copy changed", func() (bool, error) { return false, nil }, ErrMoveSourceChanged},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			ctx := context.Background()
			al := &fakeAuditLogger{}
			src := &failDeleteStore{Store: memStore(t)}
			dst := &pathHookStore{Store: memStore(t)}
			local := newMoveService(t, src, nil, al)
			remote := newMoveService(t, dst, &remoteDescriptor, al)
			const name = "c"
			seedMoved(t, local, name)

			src.armed = true
			dst.onBatch = func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
				if hasDelete(writes) {
					return tc.batch()
				}
				return dst.Store.PutAllIfAllUnchanged(ctx, guards, writes)
			}
			err := local.MoveCredential(ctx, name, remote)
			require.ErrorIs(t, err, errMoveFault, "the source delete failure is reported")
			require.ErrorIs(t, err, tc.wantCause, "the withdraw failure is reported")
			assert.Contains(t, err.Error(), "withdraw target copy")
			assert.Contains(t, storeKeys(t, dst), credentialPrefix+name, "the copy the withdraw could not remove stays")
			src.armed = false
			_, got := readValue(t, local, name, 0)
			assert.Equal(t, "v2", got, "the source is intact")
			assert.Zero(t, countAction(al, "move"))
		})
	}
}

func TestMoveCredential_RefusesATargetOfAnotherTenant(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	remoteStore := memStore(t)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	remote.tenant = "tenant-other"
	const name = "c"
	seedMoved(t, local, name)

	err := local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, ErrInvalidBackend)
	assert.Contains(t, err.Error(), "another tenant")
	assert.Empty(t, storeKeys(t, remoteStore), "a cross-tenant move writes nothing to the target")
	_, got := readValue(t, local, name, 0)
	assert.Equal(t, "v2", got, "the source keeps the credential")
	assert.Zero(t, countAction(al, "move"))
}

// TestMoveCredential_AppliedDeleteThenRecreatedSourceKeepsTarget: the source
// delete applies but reports an error, and a credential is stored under the
// name before the move settles. The tombstone carries this move's ID, so the
// delete was its own: the target copy, the only copy of what was moved, is
// kept, and the new source credential is left alone.
func TestMoveCredential_AppliedDeleteThenRecreatedSourceKeepsTarget(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	src := &pathHookStore{Store: memStore(t)}
	local := newMoveService(t, src, nil, al)
	remoteStore := memStore(t)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "c"
	seedMoved(t, local, name)

	errLost := errors.New("delete acknowledgement lost")
	fired := false
	src.onBatch = func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
		applied, err := src.Store.PutAllIfAllUnchanged(ctx, guards, writes)
		if !fired && hasDelete(writes) && applied && err == nil {
			fired = true
			require.NoError(t, src.Store.Put(ctx, credentialPrefix+name, []byte("recreated")))
			return true, errLost
		}
		return applied, err
	}
	require.NoError(t, local.MoveCredential(ctx, name, remote))
	_, got := readValue(t, remote, name, 0)
	assert.Equal(t, "v2", got, "the target copy is kept")
	_, got = readValue(t, remote, name, 1)
	assert.Equal(t, "v1", got, "the moved history is kept")
	_, got = readValue(t, local, name, 0)
	assert.Equal(t, "recreated", got, "the credential stored since is left alone")
	assert.Equal(t, 1, countAction(al, "move"))
}

// TestMoveCredential_RetryAfterLostTargetAckFinishes: the target batch
// applies but its acknowledgement is lost and the target cannot be read back
// in that attempt. A retry finds the copy a move wrote equal to its own and
// finishes from it instead of reporting ErrMoveTargetExists.
func TestMoveCredential_RetryAfterLostTargetAckFinishes(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	localStore := memStore(t)
	dst := &pathHookStore{Store: memStore(t)}
	local := newMoveService(t, localStore, nil, al)
	remote := newMoveService(t, dst, &remoteDescriptor, al)
	const name = "c"
	seedMoved(t, local, name)

	errLost := errors.New("target acknowledgement lost")
	lost := true
	dst.onBatch = func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
		applied, err := dst.Store.PutAllIfAllUnchanged(ctx, guards, writes)
		if lost && !hasDelete(writes) && applied && err == nil {
			return true, errLost
		}
		return applied, err
	}
	dst.onGet = func(key string) error {
		if lost && key == metaKey(name) {
			return errLost
		}
		return nil
	}
	err := local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, errLost)
	_, got := readValue(t, local, name, 0)
	assert.Equal(t, "v2", got, "the source keeps its copy while the target write is unknown")

	lost = false
	require.NoError(t, local.MoveCredential(ctx, name, remote), "the retry recognises its own copy")
	_, got = readValue(t, remote, name, 0)
	assert.Equal(t, "v2", got)
	_, got = readValue(t, remote, name, 1)
	assert.Equal(t, "v1", got)
	_, err = local.ReadCredential(ctx, name, 0)
	require.ErrorIs(t, err, ErrCredentialNotFound, "the source holds no copy after the retry")
	assert.Equal(t, 1, countAction(al, "move"))

	// A copy a move wrote of some other state is not this move's.
	require.NoError(t, local.CreateCredential(ctx, name, []byte("other"), CreateOptions{}))
	require.ErrorIs(t, local.MoveCredential(ctx, name, remote), ErrMoveTargetExists)
	_, got = readValue(t, remote, name, 0)
	assert.Equal(t, "v2", got, "the earlier move's copy is untouched")
}

// TestMoveCredential_TwoMovesToDifferentTargetsOnlyOneSucceeds: a second
// move of the same credential to another backend completes between the
// first move's target write and its source delete. The first finds the
// tombstone carries the other move's ID and withdraws its copy, so exactly
// one target holds the credential.
func TestMoveCredential_TwoMovesToDifferentTargetsOnlyOneSucceeds(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	dst1 := &pathHookStore{Store: memStore(t)}
	remote1 := newMoveService(t, dst1, &remoteDescriptor, al)
	other := BackendDescriptor{Name: "move-remote-2", Provider: "fake-cloud", Custody: CustodyProviderEnvelope}
	dst2 := memStore(t)
	remote2 := newMoveService(t, dst2, &other, al)
	const name = "c"
	seedMoved(t, local, name)

	ran := false
	dst1.onBatch = func(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
		applied, err := dst1.Store.PutAllIfAllUnchanged(ctx, guards, writes)
		if !ran && !hasDelete(writes) && applied && err == nil {
			ran = true
			require.NoError(t, local.MoveCredential(ctx, name, remote2), "the second move completes")
		}
		return applied, err
	}
	require.ErrorIs(t, local.MoveCredential(ctx, name, remote1), ErrMoveSourceChanged)
	assert.Empty(t, storeKeys(t, dst1), "the losing move withdraws its copy")
	_, got := readValue(t, remote2, name, 0)
	assert.Equal(t, "v2", got)
	assert.Equal(t, 1, countAction(al, "move"))
}

func TestReadCredential_MetaReadFailureReleasesValue(t *testing.T) {
	ctx := context.Background()
	st := &pathHookStore{Store: memStore(t)}
	svc := newMoveService(t, st, nil, &fakeAuditLogger{})
	require.NoError(t, svc.StoreCredential(ctx, "c", []byte("v")))

	// Fail the meta read only once the value has been read: the read is
	// refused rather than reporting a version and custody it did not see.
	svc.testHooks.afterReadValue = func() {
		st.onGet = func(key string) error {
			if key == metaKey("c") {
				return errMoveFault
			}
			return nil
		}
	}
	read, err := svc.ReadCredential(ctx, "c", 0)
	require.ErrorIs(t, err, errMoveFault)
	assert.Nil(t, read)
}

// TestReadCredential_RotationBetweenReadsRetried: a rotation landing between
// the value read and the metadata read would pair the old bytes with the
// new version number. The read is retried, so version and bytes agree.
func TestReadCredential_RotationBetweenReadsRetried(t *testing.T) {
	ctx := context.Background()
	svc := newMoveService(t, memStore(t), nil, &fakeAuditLogger{})
	require.NoError(t, svc.StoreCredential(ctx, "c", []byte("v1")))
	rotated := false
	svc.testHooks.afterReadValue = func() {
		if rotated {
			return
		}
		rotated = true
		_, err := svc.RotateCredential(ctx, "c", RotateOptions{NewValue: []byte("v2")})
		require.NoError(t, err)
	}
	read, got := readValue(t, svc, "c", 0)
	assert.True(t, rotated, "the hook ran")
	assert.Equal(t, uint64(2), read.Version)
	assert.Equal(t, "v2", got, "the bytes are the version's")
}

func TestReadCredential_ManualStrategyReportsVersion(t *testing.T) {
	ctx := context.Background()
	svc := newManualService(t)
	require.NoError(t, svc.StoreCredential(ctx, "c", []byte("v")))
	read, got := readValue(t, svc, "c", 0)
	assert.Equal(t, "v", got)
	assert.Equal(t, uint64(1), read.Version)
	assert.Equal(t, CustodyPlatform, read.Custody)
}

func TestReleasePolicy_RefusesInvalidRequests(t *testing.T) {
	ctx := context.Background()
	evidence := ReleasePolicy{Evidence: []string{"attestation"}}
	local := newMoveService(t, memStore(t), nil, &fakeAuditLogger{})
	manual := newManualService(t)

	require.ErrorIs(t, local.CreateCredential(ctx, "", []byte("v"), CreateOptions{Release: &evidence}), ErrEmptyCredentialName)
	require.ErrorIs(t, local.CreateCredential(ctx, "c", nil, CreateOptions{Release: &evidence}), ErrEmptyCredentialValue)
	err := manual.CreateCredential(ctx, "c", []byte("v"), CreateOptions{Release: &evidence})
	require.ErrorIs(t, err, ErrInvalidBackend)
	assert.Contains(t, err.Error(), "keeps no release policy")

	require.ErrorIs(t, local.SetReleasePolicy(ctx, "", evidence), ErrEmptyCredentialName)
	require.ErrorIs(t, manual.SetReleasePolicy(ctx, "c", evidence), ErrInvalidBackend)
	require.ErrorIs(t, local.SetReleasePolicy(ctx, "absent", evidence), ErrCredentialNotFound)

	_, err = local.ReleasePolicyOf(ctx, "")
	require.ErrorIs(t, err, ErrEmptyCredentialName)
}

func TestReleasePolicy_AdmissionRefused(t *testing.T) {
	ctx := context.Background()
	evidence := ReleasePolicy{Evidence: []string{"attestation"}}
	local := newMoveService(t, memStore(t), nil, &fakeAuditLogger{})
	require.NoError(t, local.CreateCredential(ctx, "c", []byte("v"), CreateOptions{Release: &evidence}))

	local.admitMu.Lock()
	require.ErrorIs(t, local.CreateCredential(cancelledContext(), "d", []byte("v"), CreateOptions{Release: &evidence}), context.Canceled)
	require.ErrorIs(t, local.SetReleasePolicy(cancelledContext(), "c", ReleasePolicy{}), context.Canceled)
	_, err := local.ReleasePolicyOf(cancelledContext(), "c")
	require.ErrorIs(t, err, context.Canceled)
	local.admitMu.Unlock()

	got, err := local.ReleasePolicyOf(ctx, "c")
	require.NoError(t, err)
	assert.Equal(t, []string{"attestation"}, got.Evidence, "the refused update left the policy")
}

func TestReleasePolicy_CreateStoreFaultWritesNoPolicy(t *testing.T) {
	ctx := context.Background()
	st := &pathHookStore{Store: memStore(t)}
	local := newMoveService(t, st, nil, &fakeAuditLogger{})
	require.NoError(t, local.StoreCredential(ctx, "warm", []byte("v")))

	st.onWrite = func() error { return errMoveFault }
	err := local.CreateCredential(ctx, "c", []byte("v"), CreateOptions{Release: &ReleasePolicy{Evidence: []string{"attestation"}}})
	require.ErrorIs(t, err, errMoveFault)
	st.onWrite = nil

	got, err := local.ReleasePolicyOf(ctx, "c")
	require.NoError(t, err)
	assert.False(t, got.OnEvidence(), "a failed create leaves no policy")
}

func TestReleasePolicy_CreateWithoutPolicyStoresPlainly(t *testing.T) {
	ctx := context.Background()
	manual := newManualService(t)
	require.NoError(t, manual.CreateCredential(ctx, "c", []byte("v"), CreateOptions{}),
		"without a release policy every strategy takes the create")
	_, got := readValue(t, manual, "c", 0)
	assert.Equal(t, "v", got)
	policy, err := manual.ReleasePolicyOf(ctx, "c")
	require.NoError(t, err)
	assert.False(t, policy.OnEvidence())
}

func TestReleasePolicy_SetThenClear(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	require.NoError(t, local.StoreCredential(ctx, "c", []byte("v")))

	evidence := ReleasePolicy{Evidence: []string{"attestation", "tpm"}}
	require.NoError(t, local.SetReleasePolicy(ctx, "c", evidence))
	evidence.Evidence[0] = "mutated"
	got, err := local.ReleasePolicyOf(ctx, "c")
	require.NoError(t, err)
	assert.Equal(t, []string{"attestation", "tpm"}, got.Evidence, "the service keeps its own copy")
	got.Evidence[0] = "mutated"
	again, err := local.ReleasePolicyOf(ctx, "c")
	require.NoError(t, err)
	assert.Equal(t, "attestation", again.Evidence[0], "a caller's copy does not alias the record")

	require.NoError(t, local.SetReleasePolicy(ctx, "c", ReleasePolicy{}))
	cleared, err := local.ReleasePolicyOf(ctx, "c")
	require.NoError(t, err)
	assert.False(t, cleared.OnEvidence())
	assert.Equal(t, 2, countAction(al, "release_policy"))
	assert.Nil(t, cloneReleasePolicy(nil))
}

func TestReleaseOnEvidenceCustodyError_Message(t *testing.T) {
	err := &ReleaseOnEvidenceCustodyError{Name: "c", Backend: "cloud", Custody: CustodyProviderPlaintext}
	msg := err.Error()
	assert.Contains(t, msg, `"c"`)
	assert.Contains(t, msg, `"cloud"`)
	assert.Contains(t, msg, string(CustodyProviderPlaintext))
	assert.ErrorIs(t, err, ErrReleaseOnEvidenceCustody)
}

func TestInvalidBackendError_MessageCarriesCause(t *testing.T) {
	cause := errors.New("factory refused")
	err := &InvalidBackendError{Name: "cloud", Reason: "open failed", Cause: cause}
	assert.True(t, strings.HasSuffix(err.Error(), ": open failed: factory refused"))
	assert.ErrorIs(t, err, ErrInvalidBackend)
	assert.ErrorIs(t, err, cause)
	assert.Equal(t, `credentials: credential backend "cloud": open failed`, (&InvalidBackendError{Name: "cloud", Reason: "open failed"}).Error())
}

func TestNewCredentialService_RefusesBackendMisconfiguration(t *testing.T) {
	_, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, testLogger(),
		withBackend(storeBackend{d: remoteDescriptor, st: memStore(t)}))
	require.ErrorIs(t, err, ErrInvalidBackend, "the manual strategy takes only the local backend")

	_, err = NewCredentialService(&Config{Strategy: StrategyBarrier}, memStore(t), testLogger(),
		withBackend(storeBackend{d: remoteDescriptor}))
	require.ErrorIs(t, err, ErrNilStore, "a backend that opens no store is refused")
}

func TestCustodyOf_UnknownVersionReadsAsCurrent(t *testing.T) {
	meta := &credentialMeta{CurrentVersion: 3, Custody: CustodyProviderEnvelope,
		History: []credentialMetaEntry{{Version: 2, Custody: CustodyPlatform}}}
	assert.Equal(t, CustodyPlatform, meta.custodyOf(2))
	assert.Equal(t, CustodyProviderEnvelope, meta.custodyOf(3))
	assert.Equal(t, CustodyProviderEnvelope, meta.custodyOf(9), "a version outside the history reads as the current custody")
}
