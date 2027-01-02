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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// storeBackend is a test backend that keeps every record in its own store,
// never in the local store it is opened with: a fake remote provider.
type storeBackend struct {
	d  BackendDescriptor
	st Store
}

func (b storeBackend) Descriptor() BackendDescriptor     { return b.d }
func (b storeBackend) Open(string, Store) (Store, error) { return b.st, nil }

// failDeleteStore fails every batch that deletes a key once armed: a store
// that takes writes and refuses the delete of a move's source. With
// applyThenFail the batch is applied before the error is returned, an
// acknowledgment lost after the commit; before runs ahead of the batch.
type failDeleteStore struct {
	Store
	armed         bool
	applyThenFail bool
	before        func()
}

var errMoveFault = errors.New("injected store fault")

func (f *failDeleteStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.armed {
		for _, w := range writes {
			if !w.Delete {
				continue
			}
			if f.before != nil {
				f.before()
			}
			if f.applyThenFail {
				if _, err := f.Store.PutAllIfAllUnchanged(ctx, guards, writes); err != nil {
					return false, err
				}
			}
			return false, errMoveFault
		}
	}
	return f.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

func memStore(t *testing.T) Store {
	t.Helper()
	st, err := NewKVStore(kvstoretest.NewGuardedMemoryStore())
	require.NoError(t, err)
	return st
}

var (
	remoteDescriptor    = BackendDescriptor{Name: "move-remote", Provider: "fake-cloud", Custody: CustodyProviderEnvelope}
	plaintextDescriptor = BackendDescriptor{Name: "move-plaintext", Provider: "fake-cloud", Custody: CustodyProviderPlaintext}
)

// newMoveService returns a barrier service over st; d nil is the local
// backend, any other keeps its records in st as a remote provider.
func newMoveService(t *testing.T, st Store, d *BackendDescriptor, al *fakeAuditLogger) *CredentialService {
	t.Helper()
	opts := []Option{WithAuditLogger(al)}
	local := st
	if d != nil {
		opts = append(opts, withBackend(storeBackend{d: *d, st: st}))
		local = memStore(t)
	}
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, local, testLogger(), opts...)
	require.NoError(t, err)
	return svc
}

func countAction(al *fakeAuditLogger, action string) int {
	n := 0
	for _, ev := range al.snapshot() {
		if ev.Action == action {
			n++
		}
	}
	return n
}

// seedMoved stores name with two versions and a rotation policy.
func seedMoved(t *testing.T, svc *CredentialService, name string) {
	t.Helper()
	seedWith(t, svc, name, nil)
}

// seedGuarded stores name as seedMoved does, with a release-on-evidence
// policy, which only a platform-custody backend keeps.
func seedGuarded(t *testing.T, svc *CredentialService, name string) {
	t.Helper()
	seedWith(t, svc, name, &ReleasePolicy{Evidence: []string{"attestation"}})
}

func seedWith(t *testing.T, svc *CredentialService, name string, release *ReleasePolicy) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, svc.CreateCredential(ctx, name, []byte("v1"), CreateOptions{Release: release}))
	_, err := svc.RotateCredential(ctx, name, RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
	require.NoError(t, svc.SetRotationPolicy(ctx, name, RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}))
}

func readValue(t *testing.T, svc *CredentialService, name string, version uint64) (*CredentialRead, string) {
	t.Helper()
	read, err := svc.ReadCredential(context.Background(), name, version)
	require.NoError(t, err)
	defer read.Value.Destroy()
	var got string
	require.NoError(t, read.Value.WithBytes(func(b []byte) error { got = string(b); return nil }))
	return read, got
}

func TestMoveCredential_BetweenLocalAndRemote(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	localStore, remoteStore := memStore(t), memStore(t)
	local := newMoveService(t, localStore, nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "moved"
	seedMoved(t, local, name)

	for _, step := range []struct {
		from, to     *CredentialService
		fromStore    Store
		wantCustody  CustodyClass
		wantMoveRecs int
	}{
		{local, remote, localStore, CustodyProviderEnvelope, 1},
		{remote, local, remoteStore, CustodyPlatform, 2},
	} {
		require.NoError(t, step.from.MoveCredential(ctx, name, step.to))
		assert.Equal(t, step.wantMoveRecs, countAction(al, "move"), "one audit record per move")
		keys, err := step.fromStore.List(ctx, "")
		require.NoError(t, err)
		for _, k := range keys {
			assert.NotContains(t, []string{credentialPrefix + name, metaKey(name), versionKey(name, 1), versionKey(name, 2)}, k,
				"the source holds no copy after the move")
		}
		_, err = step.from.ReadCredential(ctx, name, 0)
		require.ErrorIs(t, err, ErrCredentialNotFound)

		read, got := readValue(t, step.to, name, 0)
		assert.Equal(t, "v2", got)
		assert.Equal(t, uint64(2), read.Version)
		assert.Equal(t, step.wantCustody, read.Custody)
		read, got = readValue(t, step.to, name, 1)
		assert.Equal(t, "v1", got)
		assert.Equal(t, step.wantCustody, read.Custody)
		versions, err := step.to.ListCredentialVersions(ctx, name)
		require.NoError(t, err)
		require.Len(t, versions, 2)
		for _, v := range versions {
			assert.Equal(t, step.wantCustody, v.Custody)
		}
		policy, err := step.to.RotationPolicy(ctx, name)
		require.NoError(t, err)
		assert.True(t, policy.Enabled)
	}
	ev, ok := al.findByAction("move")
	require.True(t, ok)
	assert.Equal(t, "credential:"+name, ev.Resource)
	assert.Equal(t, "move-remote", ev.Attributes["to_backend"])
	assert.Equal(t, LocalBackend, ev.Attributes["backend"])
	assert.Equal(t, 2, ev.Attributes["versions"])
}

func TestMoveCredential_SourceDeleteFailsLeavesSourceIntact(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	faulty := &failDeleteStore{Store: memStore(t)}
	remoteStore := memStore(t)
	local := newMoveService(t, faulty, nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "stays"
	seedMoved(t, local, name)
	before, err := faulty.List(ctx, "")
	require.NoError(t, err)

	faulty.armed = true
	err = local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, errMoveFault)
	faulty.armed = false

	after, err := faulty.List(ctx, "")
	require.NoError(t, err)
	assert.ElementsMatch(t, before, after, "the source is unchanged")
	_, got := readValue(t, local, name, 0)
	assert.Equal(t, "v2", got)
	_, got = readValue(t, local, name, 1)
	assert.Equal(t, "v1", got)
	assert.Empty(t, storeKeys(t, remoteStore), "the target copy is withdrawn")
	assert.Zero(t, countAction(al, "move"), "a failed move writes no move record")
}

// TestMoveCredential_FailedDeleteKeepsALaterTargetWrite verifies the
// withdrawal of a failed move is guarded on every record the move wrote: a
// value written at the target after the move landed there, which leaves the
// metadata as it was, is not removed. A StoreCredential rewrites the
// metadata (it raises the version), so the write here is of the value
// alone, the case only the guard on the value catches.
func TestMoveCredential_FailedDeleteKeepsALaterTargetWrite(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	faulty := &failDeleteStore{Store: memStore(t)}
	remoteStore := memStore(t)
	local := newMoveService(t, faulty, nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "raced"
	seedMoved(t, local, name)
	metaBefore, err := remoteStore.List(ctx, MetaKeyPrefix)
	require.NoError(t, err)
	require.Empty(t, metaBefore)

	faulty.armed = true
	faulty.before = func() {
		faulty.before = nil
		raw, err := remote.store.Get(ctx, metaKey(name))
		require.NoError(t, err)
		require.NoError(t, remote.store.Put(ctx, credentialPrefix+name, []byte("newer")))
		after, err := remote.store.Get(ctx, metaKey(name))
		require.NoError(t, err)
		require.Equal(t, string(raw), string(after), "the write leaves the target's metadata as the move wrote it")
	}
	err = local.MoveCredential(ctx, name, remote)
	require.ErrorIs(t, err, errMoveFault)
	require.ErrorIs(t, err, ErrMoveSourceChanged, "the withdrawal is refused")
	faulty.armed = false

	_, got := readValue(t, remote, name, 0)
	assert.Equal(t, "newer", got, "the later target write survives")
	_, got = readValue(t, local, name, 0)
	assert.Equal(t, "v2", got, "the source keeps its copy")
	assert.Zero(t, countAction(al, "move"))
}

// TestMoveCredential_LostDeleteAckKeepsTheTargetCopy verifies a source
// delete that commits and then reports an error does not withdraw the
// target copy, which is by then the only one: the move completes.
func TestMoveCredential_LostDeleteAckKeepsTheTargetCopy(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	faulty := &failDeleteStore{Store: memStore(t), applyThenFail: true}
	local := newMoveService(t, faulty, nil, al)
	remote := newMoveService(t, memStore(t), &remoteDescriptor, al)
	const name = "acked"
	seedMoved(t, local, name)

	faulty.armed = true
	require.NoError(t, local.MoveCredential(ctx, name, remote))
	faulty.armed = false

	_, err := local.ReadCredential(ctx, name, 0)
	require.ErrorIs(t, err, ErrCredentialNotFound, "the source delete committed")
	_, got := readValue(t, remote, name, 0)
	assert.Equal(t, "v2", got)
	_, got = readValue(t, remote, name, 1)
	assert.Equal(t, "v1", got)
	assert.Equal(t, 1, countAction(al, "move"))
}

// TestMoveCredential_RunsPendingRotationCleanupFirst verifies a move of a
// credential whose completed scheduled rotation left its retention cleanup
// pending runs that cleanup first: the target receives the trimmed history
// and no pending marker.
func TestMoveCredential_RunsPendingRotationCleanupFirst(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	remote := newMoveService(t, memStore(t), &remoteDescriptor, al)
	const name = "pending"
	seedMoved(t, local, name)
	require.NoError(t, local.SetRotationPolicy(ctx, name, RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 1}))
	require.NoError(t, local.updateBarrierMeta(ctx, name, "test", func(m *credentialMeta) bool {
		m.PendingCleanup = "spent"
		return true
	}))

	require.NoError(t, local.MoveCredential(ctx, name, remote))
	meta, err := remote.loadBarrierMeta(ctx, name)
	require.NoError(t, err)
	assert.Empty(t, meta.PendingCleanup)
	assert.Empty(t, meta.History, "the policy keeps only the current version")
	versions, err := remote.ListCredentialVersions(ctx, name)
	require.NoError(t, err)
	assert.Len(t, versions, 1)
	_, err = remote.ReadCredential(ctx, name, 1)
	require.Error(t, err, "the trimmed version is not carried")
}

// TestMoveCredential_DestroyedCurrentMovesItsHistory verifies a credential
// whose current version was destroyed moves with its surviving versions and
// tombstones, and its current value stays absent at the target.
func TestMoveCredential_DestroyedCurrentMovesItsHistory(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	remoteStore := memStore(t)
	local := newMoveService(t, memStore(t), nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "hollow"
	seedMoved(t, local, name)
	require.NoError(t, local.DestroyCredentialVersions(ctx, name, 2))

	require.NoError(t, local.MoveCredential(ctx, name, remote))
	_, err := local.DescribeCredential(ctx, name)
	require.ErrorIs(t, err, ErrCredentialNotFound)

	_, got := readValue(t, remote, name, 1)
	assert.Equal(t, "v1", got)
	_, err = remote.ReadCredential(ctx, name, 0)
	require.ErrorIs(t, err, ErrVersionDestroyed)
	info, err := remote.DescribeCredential(ctx, name)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), info.CurrentVersion)
	assert.Equal(t, []uint64{2}, info.Destroyed)
	_, err = remoteStore.Get(ctx, credentialPrefix+name)
	require.Error(t, err, "no current value is written at the target")
	assert.Equal(t, 1, countAction(al, "move"))
}

func TestMoveCredential_TargetWriteFailsLeavesSourceIntact(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	remoteStore := memStore(t)
	local := newMoveService(t, memStore(t), nil, al)
	remote := newMoveService(t, remoteStore, &remoteDescriptor, al)
	const name = "taken"
	seedMoved(t, local, name)
	require.NoError(t, remote.StoreCredential(ctx, name, []byte("theirs")))

	require.ErrorIs(t, local.MoveCredential(ctx, name, remote), ErrMoveTargetExists)
	_, got := readValue(t, local, name, 0)
	assert.Equal(t, "v2", got)
	_, got = readValue(t, remote, name, 0)
	assert.Equal(t, "theirs", got)
	assert.Zero(t, countAction(al, "move"))
}

// TestReleaseOnEvidence_RefusedInProviderCustody: a backend of either
// provider custody class refuses a release-on-evidence policy on create, on
// adding it and on a move into it; only platform custody keeps one.
func TestReleaseOnEvidence_RefusedInProviderCustody(t *testing.T) {
	for _, d := range []BackendDescriptor{plaintextDescriptor, remoteDescriptor} {
		t.Run(string(d.Custody), func(t *testing.T) {
			ctx := context.Background()
			al := &fakeAuditLogger{}
			providerStore := memStore(t)
			provider := newMoveService(t, providerStore, &d, al)
			local := newMoveService(t, memStore(t), nil, al)
			evidence := ReleasePolicy{Evidence: []string{"attestation"}}

			err := provider.CreateCredential(ctx, "c", []byte("v"), CreateOptions{Release: &evidence})
			var refused *ReleaseOnEvidenceCustodyError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, d.Name, refused.Backend)
			assert.Equal(t, d.Custody, refused.Custody)
			keys, err := providerStore.List(ctx, "")
			require.NoError(t, err)
			assert.Empty(t, keys, "a refused create writes nothing")

			require.NoError(t, provider.StoreCredential(ctx, "a", []byte("v")))
			require.ErrorIs(t, provider.SetReleasePolicy(ctx, "a", evidence), ErrReleaseOnEvidenceCustody)
			got, err := provider.ReleasePolicyOf(ctx, "a")
			require.NoError(t, err)
			assert.False(t, got.OnEvidence(), "a refused add leaves no policy")
			require.NoError(t, provider.SetReleasePolicy(ctx, "a", ReleasePolicy{}), "a policy without evidence is kept")

			// A move into the provider store is refused too, and leaves
			// the source as it was.
			seedGuarded(t, local, "m")
			require.ErrorIs(t, local.MoveCredential(ctx, "m", provider), ErrReleaseOnEvidenceCustody)
			_, value := readValue(t, local, "m", 0)
			assert.Equal(t, "v2", value)
			kept, err := local.ReleasePolicyOf(ctx, "m")
			require.NoError(t, err)
			assert.Equal(t, evidence.Evidence, kept.Evidence)
			_, err = provider.ReadCredential(ctx, "m", 0)
			require.ErrorIs(t, err, ErrCredentialNotFound)
			assert.Zero(t, countAction(al, "move"))
		})
	}
}

// TestReleaseOnEvidence_MovesBetweenPlatformBackends: a platform-custody
// target takes a release-on-evidence credential with its policy.
func TestReleaseOnEvidence_MovesBetweenPlatformBackends(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	local := newMoveService(t, memStore(t), nil, al)
	other := BackendDescriptor{Name: "move-platform", Provider: "qrdb", Custody: CustodyPlatform}
	platform := newMoveService(t, memStore(t), &other, al)
	seedGuarded(t, local, "m")

	require.NoError(t, local.MoveCredential(ctx, "m", platform))
	read, value := readValue(t, platform, "m", 0)
	assert.Equal(t, "v2", value)
	assert.Equal(t, CustodyPlatform, read.Custody)
	got, err := platform.ReleasePolicyOf(ctx, "m")
	require.NoError(t, err)
	assert.Equal(t, []string{"attestation"}, got.Evidence)
	_, err = local.ReadCredential(ctx, "m", 0)
	require.ErrorIs(t, err, ErrCredentialNotFound)
	assert.Equal(t, 1, countAction(al, "move"))
}
