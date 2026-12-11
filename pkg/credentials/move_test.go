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

func (b storeBackend) Descriptor() BackendDescriptor { return b.d }
func (b storeBackend) Open(Store) (Store, error)     { return b.st, nil }

// failDeleteStore fails every batch that deletes a key once armed: a store
// that takes writes and refuses the delete of a move's source.
type failDeleteStore struct {
	Store
	armed bool
}

var errMoveFault = errors.New("injected store fault")

func (f *failDeleteStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.armed {
		for _, w := range writes {
			if w.Delete {
				return false, errMoveFault
			}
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

// seedMoved stores name with two versions, a rotation policy and a
// release policy.
func seedMoved(t *testing.T, svc *CredentialService, name string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, svc.CreateCredential(ctx, name, []byte("v1"),
		CreateOptions{Release: &ReleasePolicy{Evidence: []string{"attestation"}}}))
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
		release, err := step.to.ReleasePolicyOf(ctx, name)
		require.NoError(t, err)
		assert.Equal(t, []string{"attestation"}, release.Evidence)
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
	keys, err := remoteStore.List(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, keys, "the target copy is withdrawn")
	assert.Zero(t, countAction(al, "move"), "a failed move writes no move record")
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

func TestReleaseOnEvidence_RefusedInProviderPlaintext(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	plaintextStore := memStore(t)
	plain := newMoveService(t, plaintextStore, &plaintextDescriptor, al)
	local := newMoveService(t, memStore(t), nil, al)
	evidence := ReleasePolicy{Evidence: []string{"attestation"}}

	err := plain.CreateCredential(ctx, "c", []byte("v"), CreateOptions{Release: &evidence})
	var refused *ReleaseOnEvidenceCustodyError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "move-plaintext", refused.Backend)
	keys, err := plaintextStore.List(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, keys, "a refused create writes nothing")

	require.NoError(t, plain.StoreCredential(ctx, "a", []byte("v")))
	require.ErrorIs(t, plain.SetReleasePolicy(ctx, "a", evidence), ErrReleaseOnEvidenceCustody)
	require.NoError(t, plain.SetReleasePolicy(ctx, "a", ReleasePolicy{}), "a policy without evidence is kept")

	// A move into the plaintext store is refused too, and leaves the
	// source as it was.
	require.NoError(t, local.CreateCredential(ctx, "m", []byte("v"), CreateOptions{Release: &evidence}))
	require.ErrorIs(t, local.MoveCredential(ctx, "m", plain), ErrReleaseOnEvidenceCustody)
	_, got := readValue(t, local, "m", 0)
	assert.Equal(t, "v", got)
	assert.Zero(t, countAction(al, "move"))
}
