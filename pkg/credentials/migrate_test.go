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
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

var errInjected = errors.New("injected store failure")

// faultyStore fails the named operation on the named key, once.
type faultyStore struct {
	Store
	mu    sync.Mutex
	op    string
	key   string
	fired bool
}

func (f *faultyStore) fail(op, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.fired && f.op == op && f.key == key {
		f.fired = true
		return errInjected
	}
	return nil
}

func (f *faultyStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := f.fail("get", key); err != nil {
		return nil, err
	}
	return f.Store.Get(ctx, key)
}

func (f *faultyStore) Put(ctx context.Context, key string, value []byte) error {
	if err := f.fail("put", key); err != nil {
		return err
	}
	return f.Store.Put(ctx, key, value)
}

func (f *faultyStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := f.fail("putifabsent", key); err != nil {
		return false, err
	}
	return f.Store.PutIfAbsent(ctx, key, value)
}

func (f *faultyStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	for _, w := range writes {
		if err := f.fail("putall", w.Key); err != nil {
			return false, err
		}
	}
	return f.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (f *faultyStore) Delete(ctx context.Context, key string) error {
	if err := f.fail("delete", key); err != nil {
		return err
	}
	return f.Store.Delete(ctx, key)
}

func (f *faultyStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := f.fail("list", prefix); err != nil {
		return nil, err
	}
	return f.Store.List(ctx, prefix)
}

var _ Store = (*faultyStore)(nil)

// A resolution must not run against a destination the store move has not
// filled yet: there it misses the import marker still in the source and
// imports the settled legacy copy over the newer value.
func TestResolveMigrationConflict_WaitsForPendingMove(t *testing.T) {
	ctx := context.Background()
	legacyA, raw, moved := seal.NewMemoryBackend(), seal.NewMemoryBackend(), seal.NewMemoryBackend()
	shared := &faultyStore{Store: raw, fired: true}
	legacyB := &faultyStore{Store: seal.NewMemoryBackend()}
	writeLegacy(t, legacyA, "db", "v2", "v1", nil)
	writeLegacy(t, legacyB, "db", "kept", "kept-old", nil)
	require.NoError(t, newMigratingService(t, legacyA).BindStore(ctx, raw))
	nodeB := newMigratingService(t, legacyB)
	require.NoError(t, nodeB.BindStore(ctx, raw))

	// The import commits, then the note that opens the cleanup fails.
	legacyB.mu.Lock()
	legacyB.op, legacyB.key, legacyB.fired = "put", legacyMigrationNotePrefix+"db", false
	legacyB.mu.Unlock()
	require.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport), errInjected)
	_, err := nodeB.rotateBarrier(ctx, "db", RotateOptions{NewValue: []byte("newer")})
	require.NoError(t, err)

	arm := func() {
		shared.mu.Lock()
		shared.op, shared.key, shared.fired = "list", layoutPrefixes[0], false
		shared.mu.Unlock()
	}
	arm()
	require.NoError(t, nodeB.BindStoreFrom(ctx, moved, shared), "a failed move does not fail the bind")
	arm()
	require.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport), errInjected,
		"resolution refuses while the move is pending")

	require.NoError(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport))
	assert.Equal(t, "newer", retrieveString(t, nodeB, "db"), "the settled legacy copy is not imported again")
	assert.Empty(t, legacyKeys(t, legacyB), "the kept copy is deleted")
	conflicts, err := nodeB.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
}

// writeLegacy writes a credential under the old credentials/ layout: value
// as version 2, prior as retained version 1, and policy in its meta.
func writeLegacy(t *testing.T, st Store, name, value, prior string, policy *RotationPolicy) {
	t.Helper()
	ctx := context.Background()
	created := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	meta, err := json.Marshal(credentialMeta{
		CurrentVersion: 2,
		History:        []credentialMetaEntry{{Version: 1, CreatedAt: created}},
		Policy:         policy,
	})
	require.NoError(t, err)
	require.NoError(t, st.Put(ctx, legacyCredentialPrefix+name, []byte(value)))
	require.NoError(t, st.Put(ctx, legacyCredentialPrefix+name+metaSuffix, meta))
	require.NoError(t, st.Put(ctx, legacyCredentialPrefix+name+versionPrefix+"1", []byte(prior)))
}

// legacyKeys lists the legacy store's keys, sorted.
func legacyKeys(t *testing.T, st Store) []string {
	t.Helper()
	keys, err := st.List(context.Background(), legacyCredentialPrefix)
	require.NoError(t, err)
	notes, err := st.List(context.Background(), legacyMigrationNotePrefix)
	require.NoError(t, err)
	keys = append(keys, notes...)
	sort.Strings(keys)
	return keys
}

func newMigratingService(t *testing.T, legacy Store, opts ...Option) *CredentialService {
	t.Helper()
	return newUnboundServiceWith(t, append([]Option{WithLegacyStore(legacy)}, opts...)...)
}

func retrieveString(t *testing.T, svc *CredentialService, name string) string {
	t.Helper()
	got, err := svc.retrieveBytes(context.Background(), name)
	require.NoError(t, err)
	return string(got)
}

func versionString(t *testing.T, svc *CredentialService, name string, v uint64) string {
	t.Helper()
	got, err := svc.retrieveVersionBytes(context.Background(), name, v)
	require.NoError(t, err)
	return string(got)
}

// TestNewCredentialService_BarrierStoreMigratesBaseLayout proves an embedder
// that upgrades and builds the service directly over its seal barrier, with
// no WithLegacyStore, keeps every credential and version it stored under the
// previous layout: the constructor takes the barrier as its legacy store and
// migrates its old records in place before the first operation.
func TestNewCredentialService_BarrierStoreMigratesBaseLayout(t *testing.T) {
	b := newTestBarrier(t)
	writeLegacy(t, b, "db", "v2", "v1", nil)

	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, b, testLogger())
	require.NoError(t, err)

	assert.Equal(t, "v2", retrieveString(t, svc, "db"))
	assert.Equal(t, "v1", versionString(t, svc, "db", 1))
	names, err := svc.ListCredentials(context.Background())
	require.NoError(t, err)
	assert.Contains(t, names, "db")
	assert.Empty(t, legacyKeys(t, b))
}

var testPolicy = &RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}

// TestMigrateLegacy_SingleNode verifies a name written on one node migrates
// fully: value, versions and policy reach the replicated store, and the old
// records are deleted.
func TestMigrateLegacy_SingleNode(t *testing.T) {
	ctx := context.Background()
	legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
	al := &fakeAuditLogger{}

	svc := newMigratingService(t, legacy, WithAuditLogger(al))
	require.NoError(t, svc.BindStore(ctx, shared))

	assert.Equal(t, "v2", retrieveString(t, svc, "db"))
	assert.Equal(t, "v1", versionString(t, svc, "db", 1))
	got, err := svc.RotationPolicy(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, *testPolicy, got)
	names, err := svc.ListCredentials(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"db"}, names)
	assert.Empty(t, legacyKeys(t, legacy))
	conflicts, err := svc.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
	ev, ok := al.findByAction("migrate")
	require.True(t, ok)
	assert.Equal(t, audit.OutcomeSuccess, ev.Outcome)
}

// A credential name may contain '#', so a legacy credential can carry any
// suffix a migration record ever had. It migrates with its value beside the
// credential it shares a stem with, and is never read as a migration note.
func TestMigrateLegacy_NameEndingInMigratedSurvives(t *testing.T) {
	ctx := context.Background()
	legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
	writeLegacy(t, legacy, "db#migrated", "other-v2", "other-v1", nil)

	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared))

	assert.Equal(t, "v2", retrieveString(t, svc, "db"))
	assert.Equal(t, "v1", versionString(t, svc, "db", 1))
	assert.Equal(t, "other-v2", retrieveString(t, svc, "db#migrated"))
	assert.Equal(t, "other-v1", versionString(t, svc, "db#migrated", 1))
	assert.Empty(t, legacyKeys(t, legacy))
	conflicts, err := svc.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)

	later := newMigratingService(t, seal.NewMemoryBackend())
	require.NoError(t, later.BindStore(ctx, shared))
	assert.Equal(t, "v2", retrieveString(t, later, "db"))
	assert.Equal(t, "other-v2", retrieveString(t, later, "db#migrated"))
}

// TestMigrateLegacy_IdenticalLaterNode verifies a later node whose copy is
// byte-identical deletes its old records and reports no conflict.
func TestMigrateLegacy_IdenticalLaterNode(t *testing.T) {
	ctx := context.Background()
	legacyA, legacyB, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacyA, "db", "v2", "v1", testPolicy)
	writeLegacy(t, legacyB, "db", "v2", "v1", testPolicy)

	nodeA := newMigratingService(t, legacyA)
	require.NoError(t, nodeA.BindStore(ctx, shared))
	// A rotation after A migrated must survive B's migration.
	_, err := nodeA.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("v3")})
	require.NoError(t, err)

	nodeB := newMigratingService(t, legacyB)
	require.NoError(t, nodeB.BindStore(ctx, shared))

	assert.Empty(t, legacyKeys(t, legacyB))
	conflicts, err := nodeB.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
	assert.Equal(t, "v3", retrieveString(t, nodeB, "db"))
}

// TestMigrateLegacy_DifferingLaterNode verifies a later node whose copy
// differs keeps its old records untouched and reports the conflict to the
// log's caller, the audit log and the conflict list.
func TestMigrateLegacy_DifferingLaterNode(t *testing.T) {
	ctx := context.Background()
	legacyA, legacyB, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacyA, "db", "v2", "v1", testPolicy)
	writeLegacy(t, legacyB, "db", "other", "v1", nil)
	writeLegacy(t, legacyB, "api", "tok", "tok0", nil)
	before := legacyKeys(t, legacyB)
	al := &fakeAuditLogger{}

	nodeA := newMigratingService(t, legacyA)
	require.NoError(t, nodeA.BindStore(ctx, shared))
	nodeB := newMigratingService(t, legacyB, WithAuditLogger(al))
	require.NoError(t, nodeB.BindStore(ctx, shared))

	conflicts, err := nodeB.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	assert.Equal(t, CredentialMigrationConflictError{Name: "db", Value: true, Policy: true}, conflicts[0])
	assert.Equal(t, "v2", retrieveString(t, nodeB, "db"), "the first node's copy is the record")
	assert.Equal(t, "tok", retrieveString(t, nodeB, "api"), "a name only B holds migrates")

	dbKeys := []string{
		legacyCredentialPrefix + "db",
		legacyCredentialPrefix + "db" + metaSuffix,
		legacyCredentialPrefix + "db" + versionPrefix + "1",
	}
	assert.Len(t, before, 6)
	assert.Equal(t, dbKeys, legacyKeys(t, legacyB), "the differing copy is kept untouched")
	value, err := legacyB.Get(ctx, legacyCredentialPrefix+"db")
	require.NoError(t, err)
	assert.Equal(t, "other", string(value))

	var conflictEv *audit.AuditEvent
	al.mu.Lock()
	for i := range al.events {
		if al.events[i].Action == "migrate" && al.events[i].Outcome == audit.OutcomeFailure {
			conflictEv = &al.events[i]
		}
	}
	al.mu.Unlock()
	require.NotNil(t, conflictEv)
	assert.Equal(t, "credential:db", conflictEv.Resource)
	assert.Equal(t, []string{"value", "policy"}, conflictEv.Attributes["conflict"])
}

// TestMigrateLegacy_DiffersFromLiveRecord verifies a copy that differs from
// a record written on the replicated layout before any node migrated is a
// conflict, and the live record is kept.
func TestMigrateLegacy_DiffersFromLiveRecord(t *testing.T) {
	ctx := context.Background()
	legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	live := newUnboundService(t)
	require.NoError(t, live.BindStore(ctx, shared))
	require.NoError(t, live.StoreCredential(ctx, "db", []byte("live")))
	writeLegacy(t, legacy, "db", "v2", "v1", nil)

	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared))

	conflicts, err := svc.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	assert.True(t, conflicts[0].Value)
	assert.Equal(t, "live", retrieveString(t, svc, "db"))
	assert.Len(t, legacyKeys(t, legacy), 3)
}

// TestMigrateLegacy_CrashWritingRecords verifies a run interrupted after its
// claim, with only part of its records written, finishes on the re-run with
// the same result as an uninterrupted run.
func TestMigrateLegacy_CrashWritingRecords(t *testing.T) {
	ctx := context.Background()
	legacy, mem := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
	shared := &faultyStore{Store: mem, op: "putall", key: credentialPrefix + "db"}

	first := newMigratingService(t, legacy)
	require.NoError(t, first.BindStore(ctx, shared), "a failed migration leaves the store bound")
	require.True(t, shared.fired)
	assert.Len(t, legacyKeys(t, legacy), 3, "nothing is deleted before the copy is written")
	// The value is read from the store itself: a retrieve through the
	// service would run the unfinished migration again first.
	_, err := mem.Get(ctx, credentialPrefix+"db")
	require.ErrorIs(t, err, seal.ErrSecretNotFound)

	rerun := newMigratingService(t, legacy)
	require.NoError(t, rerun.BindStore(ctx, shared))
	assert.Equal(t, "v2", retrieveString(t, rerun, "db"))
	assert.Equal(t, "v1", versionString(t, rerun, "db", 1))
	assert.Empty(t, legacyKeys(t, legacy))
	conflicts, err := rerun.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
}

// TestMigrateLegacy_CrashThenPeerDeletes verifies a delete a peer completes
// while an interrupted migration's claim is pending fences that migration:
// the retry restores none of the deleted value, history or policy.
func TestMigrateLegacy_CrashThenPeerDeletes(t *testing.T) {
	ctx := context.Background()
	legacy, mem := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
	shared := &faultyStore{Store: mem, op: "putall", key: credentialPrefix + "db"}
	require.NoError(t, newMigratingService(t, legacy).BindStore(ctx, shared))
	require.True(t, shared.fired)
	peer := newUnboundService(t)
	require.NoError(t, peer.BindStore(ctx, mem))
	claim, ok, err := peer.loadClaim(ctx, MigrationClaimPrefix+"db")
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, claim.Complete, "the interrupted install leaves its claim pending")

	require.NoError(t, peer.StoreCredential(ctx, "db", []byte("fresh")))
	require.NoError(t, peer.DeleteCredential(ctx, "db"))

	rerun := newMigratingService(t, legacy)
	require.NoError(t, rerun.BindStore(ctx, shared))
	_, err = rerun.retrieveBytes(ctx, "db")
	assert.ErrorIs(t, err, ErrCredentialNotFound, "the deleted credential stays deleted")
	for _, key := range []string{credentialPrefix + "db", metaKey("db"), versionKey("db", 1)} {
		_, err = mem.Get(ctx, key)
		assert.ErrorIs(t, err, seal.ErrSecretNotFound, "no legacy record is restored at %s", key)
	}
	assert.Empty(t, legacyKeys(t, legacy), "the fenced legacy copy is removed")
	conflicts, err := rerun.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
}

// putAllHookStore runs onPutAll before each guarded batch reaches the store.
type putAllHookStore struct {
	Store
	onPutAll func(writes []kvstore.KV)
}

func (h *putAllHookStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if h.onPutAll != nil {
		h.onPutAll(writes)
	}
	return h.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

// An upgraded node with no legacy copy stores and deletes a credential
// before a node holding a pre-upgrade copy of it migrates. No claim existed
// when the delete ran, so the delete leaves a tombstone, and the later
// migration deletes its copy and restores none of the value, history or
// policy. The second case writes a pending claim between the delete's read
// of the claim and its batch: the batch fails its guard, the delete takes
// its selection again and fences that claim too.
func TestMigrateLegacy_DeleteBeforePeerMigrates(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name           string
		racing, stored bool
	}{
		{name: "no claim", stored: true},
		{name: "claim written mid-delete", racing: true, stored: true},
		// The replicated store holds nothing under the name while a
		// peer still has a pre-upgrade copy: the delete still leaves
		// the tombstone that settles it.
		{name: "never stored"},
	} {
		racing := tc.racing
		t.Run(tc.name, func(t *testing.T) {
			mem := seal.NewMemoryBackend()
			shared := &putAllHookStore{Store: mem}
			nodeA := newUnboundService(t)
			require.NoError(t, nodeA.BindStore(ctx, shared))
			if tc.stored {
				require.NoError(t, nodeA.StoreCredential(ctx, "db", []byte("fresh")))
			}
			fired := false
			if racing {
				shared.onPutAll = func(writes []kvstore.KV) {
					if fired || !slices.ContainsFunc(writes, func(w kvstore.KV) bool {
						return w.Key == metaKey("db") && w.Delete
					}) {
						return
					}
					fired = true
					pending, err := json.Marshal(migrationClaim{Digest: "peer"})
					require.NoError(t, err)
					require.NoError(t, mem.Put(ctx, MigrationClaimPrefix+"db", pending))
				}
			}
			require.NoError(t, nodeA.DeleteCredential(ctx, "db"))
			assert.Equal(t, racing, fired)
			claim, ok, err := nodeA.loadClaim(ctx, MigrationClaimPrefix+"db")
			require.NoError(t, err)
			require.True(t, ok, "the delete leaves a claim")
			assert.True(t, claim.Deleted && claim.Complete, "the claim standing after the delete is a tombstone")

			legacy := seal.NewMemoryBackend()
			writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
			nodeB := newMigratingService(t, legacy)
			require.NoError(t, nodeB.BindStore(ctx, mem))
			_, err = nodeB.retrieveBytes(ctx, "db")
			assert.ErrorIs(t, err, ErrCredentialNotFound, "the deleted credential stays deleted")
			for _, key := range []string{credentialPrefix + "db", metaKey("db"), versionKey("db", 1)} {
				_, err = mem.Get(ctx, key)
				assert.ErrorIs(t, err, seal.ErrSecretNotFound, "no legacy record is restored at %s", key)
			}
			assert.Empty(t, legacyKeys(t, legacy), "the settled legacy copy is removed")
			conflicts, err := nodeB.ListMigrationConflicts(ctx)
			require.NoError(t, err)
			assert.Empty(t, conflicts)
		})
	}
}

// TestDeleteCredential_AbsentNameTombstonedOnce: deleting a name the store
// never held writes the tombstone once; a repeated delete finds the claim
// already settled and writes nothing.
func TestDeleteCredential_AbsentNameTombstonedOnce(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	shared := &putAllHookStore{Store: mem}
	svc := newUnboundService(t)
	require.NoError(t, svc.BindStore(ctx, shared))
	batches := 0
	shared.onPutAll = func([]kvstore.KV) { batches++ }

	require.NoError(t, svc.DeleteCredential(ctx, "gone"))
	assert.Equal(t, 1, batches, "the first delete writes the tombstone")
	claim, ok, err := svc.loadClaim(ctx, MigrationClaimPrefix+"gone")
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, claim.Deleted && claim.Complete)

	require.NoError(t, svc.DeleteCredential(ctx, "gone"))
	assert.Equal(t, 1, batches, "a repeated delete of a tombstoned absent name writes nothing")
}

// TestMigrateLegacy_CrashThenPeerDeletesAndRestores verifies a credential
// stored again after the fencing delete is kept: the retried migration
// does not overwrite it with the legacy copy.
func TestMigrateLegacy_CrashThenPeerDeletesAndRestores(t *testing.T) {
	ctx := context.Background()
	legacy, mem := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
	shared := &faultyStore{Store: mem, op: "putall", key: credentialPrefix + "db"}
	require.NoError(t, newMigratingService(t, legacy).BindStore(ctx, shared))
	require.True(t, shared.fired)

	peer := newUnboundService(t)
	require.NoError(t, peer.BindStore(ctx, mem))
	require.NoError(t, peer.StoreCredential(ctx, "db", []byte("fresh")))
	require.NoError(t, peer.DeleteCredential(ctx, "db"))
	require.NoError(t, peer.StoreCredential(ctx, "db", []byte("again")))

	rerun := newMigratingService(t, legacy)
	require.NoError(t, rerun.BindStore(ctx, shared))
	assert.Equal(t, "again", retrieveString(t, rerun, "db"), "the credential stored after the delete is kept")
	_, err := mem.Get(ctx, versionKey("db", 1))
	assert.ErrorIs(t, err, seal.ErrSecretNotFound, "no legacy record is added at %s", versionKey("db", 1))
	requireStoreOwnMeta(t, mem, "db")
	assert.Empty(t, legacyKeys(t, legacy))
}

// requireStoreOwnMeta fails unless name's metadata record in store is the
// one a single store writes (version 1, no history, no policy): nothing of a
// legacy record is mixed into it.
func requireStoreOwnMeta(t *testing.T, store Store, name string) {
	t.Helper()
	raw, err := store.Get(context.Background(), metaKey(name))
	require.NoError(t, err, "the store writes its own metadata record")
	var meta credentialMeta
	require.NoError(t, json.Unmarshal(raw, &meta))
	assert.Equal(t, uint64(1), meta.CurrentVersion, "the stored value is version 1")
	assert.Empty(t, meta.History, "no legacy history is added")
	assert.Nil(t, meta.Policy, "no legacy rotation policy is added")
}

// TestMigrateLegacy_CrashDeletingLegacy verifies a run interrupted while it
// deletes the old records finishes the deletion on the re-run, instead of
// taking what is left for a differing copy.
func TestMigrateLegacy_CrashDeletingLegacy(t *testing.T) {
	ctx := context.Background()
	mem, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, mem, "db", "v2", "v1", testPolicy)
	legacy := &faultyStore{Store: mem, op: "delete", key: legacyCredentialPrefix + "db" + metaSuffix}

	first := newMigratingService(t, legacy)
	require.NoError(t, first.BindStore(ctx, shared))
	require.True(t, legacy.fired)
	assert.NotContains(t, legacyKeys(t, mem), legacyCredentialPrefix+"db"+versionPrefix+"1")

	rerun := newMigratingService(t, legacy)
	require.NoError(t, rerun.BindStore(ctx, shared))
	assert.Empty(t, legacyKeys(t, mem))
	conflicts, err := rerun.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
	assert.Equal(t, "v2", retrieveString(t, rerun, "db"))
}

// TestMigrateLegacy_RerunIsIdempotent verifies a second run after a
// complete one changes nothing.
func TestMigrateLegacy_RerunIsIdempotent(t *testing.T) {
	ctx := context.Background()
	legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", nil)
	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared))
	keys, err := shared.List(ctx, "")
	require.NoError(t, err)

	again := newMigratingService(t, legacy)
	require.NoError(t, again.BindStore(ctx, shared))
	after, err := shared.List(ctx, "")
	require.NoError(t, err)
	assert.ElementsMatch(t, keys, after)
	assert.Equal(t, "v2", retrieveString(t, again, "db"))
}

// TestMigrateLegacy_UnreadableLegacyRetried verifies a migration whose
// legacy store cannot be listed leaves the store bound and runs again on
// the next verb.
func TestMigrateLegacy_UnreadableLegacyRetried(t *testing.T) {
	ctx := context.Background()
	mem, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, mem, "db", "v2", "v1", nil)
	legacy := &faultyStore{Store: mem, op: "list", key: legacyCredentialPrefix}

	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared))
	require.NoError(t, svc.StoreCredential(ctx, "other", []byte("x")), "the store is bound")

	conflicts, err := svc.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
	assert.Equal(t, "v2", retrieveString(t, svc, "db"))
}

// TestMigrateLegacy_NothingToMigrate verifies a service with no legacy
// store, or of the manual strategy, migrates nothing.
func TestMigrateLegacy_NothingToMigrate(t *testing.T) {
	ctx := context.Background()
	svc := newUnboundService(t)
	require.NoError(t, svc.BindStore(ctx, seal.NewMemoryBackend()))
	require.NoError(t, svc.MigrateLegacy(ctx))

	legacy := seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", nil)
	manual, err := NewCredentialService(nil, nil, testLogger(), WithLegacyStore(legacy))
	require.NoError(t, err)
	require.NoError(t, manual.MigrateLegacy(ctx))
	assert.Len(t, legacyKeys(t, legacy), 3)
}

// conflictedNode returns node B holding a differing copy of "db".
func conflictedNode(t *testing.T, opts ...Option) (*CredentialService, Store) {
	t.Helper()
	ctx := context.Background()
	legacyA, legacyB, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacyA, "db", "v2", "v1", nil)
	writeLegacy(t, legacyB, "db", "kept", "kept-old", nil)
	require.NoError(t, newMigratingService(t, legacyA).BindStore(ctx, shared))
	nodeB := newMigratingService(t, legacyB, opts...)
	require.NoError(t, nodeB.BindStore(ctx, shared))
	conflicts, err := nodeB.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	return nodeB, legacyB
}

// TestResolveMigrationConflict_Import verifies importing writes the kept
// value as a new version, retains the replaced one, deletes the kept copy
// and audits what it did not carry over.
func TestResolveMigrationConflict_Import(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	nodeB, legacyB := conflictedNode(t, WithAuditLogger(al))

	require.NoError(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport))

	assert.Equal(t, "kept", retrieveString(t, nodeB, "db"))
	assert.Equal(t, "v2", versionString(t, nodeB, "db", 2), "the replaced version is retained")
	assert.Empty(t, legacyKeys(t, legacyB))
	conflicts, err := nodeB.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
	ev, ok := al.findByAction("migrate_resolve")
	require.True(t, ok)
	assert.Equal(t, "import", ev.Attributes["resolution"])
	assert.Equal(t, uint64(3), ev.Attributes["new_version"])
	assert.Equal(t, []string{metaSuffix, versionPrefix + "1"}, ev.Attributes["dropped_records"])
}

// TestResolveMigrationConflict_ImportRetriedAfterCleanupFailure verifies an
// import whose cleanup failed is not imported again: the retry creates no
// version, leaves a credential rotated since in place, and only finishes
// deleting the kept copy.
func TestResolveMigrationConflict_ImportRetriedAfterCleanupFailure(t *testing.T) {
	ctx := context.Background()
	// setup leaves node B's import of its kept copy committed and the
	// cleanup that follows it failed.
	setup := func(t *testing.T) (*CredentialService, *faultyStore, func(op, key string)) {
		t.Helper()
		legacyA, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
		legacyB := &faultyStore{Store: seal.NewMemoryBackend()}
		writeLegacy(t, legacyA, "db", "v2", "v1", nil)
		writeLegacy(t, legacyB, "db", "kept", "kept-old", nil)
		require.NoError(t, newMigratingService(t, legacyA).BindStore(ctx, shared))
		nodeB := newMigratingService(t, legacyB)
		require.NoError(t, nodeB.BindStore(ctx, shared))
		arm := func(op, key string) {
			legacyB.mu.Lock()
			defer legacyB.mu.Unlock()
			legacyB.op, legacyB.key, legacyB.fired = op, key, false
		}
		// The import commits, then the note that opens the cleanup fails.
		arm("put", legacyMigrationNotePrefix+"db")
		require.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport), errInjected)
		assert.Equal(t, "kept", retrieveString(t, nodeB, "db"))
		return nodeB, legacyB, arm
	}
	requireSettled := func(t *testing.T, nodeB *CredentialService, legacyB *faultyStore) {
		t.Helper()
		assert.Empty(t, legacyKeys(t, legacyB), "the kept copy is deleted")
		conflicts, err := nodeB.ListMigrationConflicts(ctx)
		require.NoError(t, err)
		assert.Empty(t, conflicts)
	}

	t.Run("plain retry", func(t *testing.T) {
		nodeB, legacyB, arm := setup(t)
		_, err := nodeB.rotateBarrier(ctx, "db", RotateOptions{NewValue: []byte("newer")})
		require.NoError(t, err)
		requireUntouched := func(msg string) {
			t.Helper()
			meta, err := nodeB.loadBarrierMeta(ctx, "db")
			require.NoError(t, err)
			assert.Equal(t, uint64(4), meta.CurrentVersion, msg)
			assert.Equal(t, "newer", retrieveString(t, nodeB, "db"), msg)
		}

		// The retry gets as far as deleting the kept copy, which fails.
		arm("delete", legacyCredentialPrefix+"db")
		require.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport), errInjected)
		requireUntouched("a retried import must not import the kept copy again")

		require.NoError(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport))
		requireUntouched("finishing the cleanup must not import the kept copy again")
		requireSettled(t, nodeB, legacyB)
	})

	t.Run("retry after delete", func(t *testing.T) {
		nodeB, legacyB, _ := setup(t)
		require.NoError(t, nodeB.DeleteCredential(ctx, "db"))

		require.NoError(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport))
		_, err := nodeB.retrieveBytes(ctx, "db")
		assert.ErrorIs(t, err, ErrCredentialNotFound, "a retried import must not recreate a deleted credential")
		requireSettled(t, nodeB, legacyB)
	})

	t.Run("retry after replacement", func(t *testing.T) {
		nodeB, legacyB, _ := setup(t)
		require.NoError(t, nodeB.DeleteCredential(ctx, "db"))
		require.NoError(t, nodeB.StoreCredential(ctx, "db", []byte("replacement")))
		before, err := nodeB.loadBarrierMeta(ctx, "db")
		require.NoError(t, err)

		require.NoError(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport))
		after, err := nodeB.loadBarrierMeta(ctx, "db")
		require.NoError(t, err)
		assert.Equal(t, before.CurrentVersion, after.CurrentVersion, "a retried import must not rotate over a replacement")
		assert.Equal(t, "replacement", retrieveString(t, nodeB, "db"))
		requireSettled(t, nodeB, legacyB)
	})
}

// getHookStore runs onGet after each read, with the key read, so a test can
// place another service's work between two reads of one operation.
type getHookStore struct {
	Store
	onGet func(key string)
}

func (g *getHookStore) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := g.Store.Get(ctx, key)
	if g.onGet != nil {
		g.onGet(key)
	}
	return value, err
}

// Each request derives its own service, so two resolutions of one tenant's
// conflict do not share a lock: both can find the copy not yet imported
// before either commits. The second must then be refused by the write itself.
func TestResolveMigrationConflict_ImportRacingAcrossDerivedServices(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	home := &getHookStore{Store: newHomeStore(t)}
	legacyA := seal.NewMemoryBackend()
	legacyB := newLegacyBarrier(t)
	writeLegacy(t, legacyA, "db", "v2", "v1", nil)
	writeLegacy(t, legacyB, "db", "kept", "kept-old", nil)
	require.NoError(t, newMigratingService(t, legacyA).BindStore(ctx, home))
	parent := newUnboundServiceWith(t, WithAuditLogger(al))
	first, err := parent.ForTenant(ctx, "tenant-a", home, legacyB)
	require.NoError(t, err)
	second, err := parent.ForTenant(ctx, "tenant-a", home, legacyB)
	require.NoError(t, err)
	for _, svc := range []*CredentialService{first, second} {
		conflicts, err := svc.ListMigrationConflicts(ctx)
		require.NoError(t, err)
		require.Len(t, conflicts, 1)
	}

	// The second resolution reads the metadata and finds nothing imported;
	// before it writes, the first one imports the copy and the credential
	// is rotated.
	fired := false
	home.onGet = func(key string) {
		if fired || key != metaKey("db") {
			return
		}
		fired = true
		require.NoError(t, first.ResolveMigrationConflict(ctx, "db", MigrationImport))
		_, err := first.rotateBarrier(ctx, "db", RotateOptions{NewValue: []byte("newer")})
		require.NoError(t, err)
	}
	require.NoError(t, second.ResolveMigrationConflict(ctx, "db", MigrationImport))
	home.onGet = nil
	require.True(t, fired)

	assert.Equal(t, "newer", retrieveString(t, second, "db"), "a rotation since the import is not replaced")
	meta, err := second.loadBarrierMeta(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, uint64(4), meta.CurrentVersion, "the copy is imported as one version")
	imports, err := second.store.List(ctx, MigrationImportPrefix)
	require.NoError(t, err)
	assert.Len(t, imports, 1, "the import is recorded once, outside the credential's metadata")
	assert.Empty(t, legacyKeys(t, legacyB))
	conflicts, err := second.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)

	var created, already int
	al.mu.Lock()
	defer al.mu.Unlock()
	for _, ev := range al.events {
		if ev.Attributes["resolution"] != string(MigrationImport) {
			continue
		}
		if _, ok := ev.Attributes["new_version"]; ok {
			created++
		}
		if ev.Attributes["already_imported"] == true {
			already++
		}
	}
	assert.Equal(t, 1, created, "exactly one resolution creates a version")
	assert.Equal(t, 1, already, "the other reports the copy already imported")
}

// When another derived service commits the same copy between this one's
// import-record check and its batch, the refused batch re-reads the import
// record; a failure of that read surfaces, and nothing is written twice.
func TestResolveMigrationConflict_ImportRecordReadFailsAfterRefusedBatch(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	faulty := &faultyStore{Store: newHomeStore(t), fired: true}
	home := &getHookStore{Store: getFaultStore{faulty}}
	legacyA := seal.NewMemoryBackend()
	legacyB := newLegacyBarrier(t)
	writeLegacy(t, legacyA, "db", "v2", "v1", nil)
	writeLegacy(t, legacyB, "db", "kept", "kept-old", nil)
	require.NoError(t, newMigratingService(t, legacyA).BindStore(ctx, home))
	parent := newUnboundServiceWith(t, WithAuditLogger(al))
	first, err := parent.ForTenant(ctx, "tenant-a", home, legacyB)
	require.NoError(t, err)
	second, err := parent.ForTenant(ctx, "tenant-a", home, legacyB)
	require.NoError(t, err)
	imported := importKey("db", keptCopyDigest(t, second, "db"))

	fired := false
	home.onGet = func(key string) {
		if fired || key != metaKey("db") {
			return
		}
		fired = true
		require.NoError(t, first.ResolveMigrationConflict(ctx, "db", MigrationImport))
		faulty.mu.Lock()
		faulty.op, faulty.key, faulty.fired = "get", imported, false
		faulty.mu.Unlock()
	}
	err = second.ResolveMigrationConflict(ctx, "db", MigrationImport)
	home.onGet = nil
	require.True(t, fired)
	require.ErrorIs(t, err, errInjected)
	var opErr *OperationError
	require.ErrorAs(t, err, &opErr)
	assert.Equal(t, "read migration import", opErr.Op)

	imports, err := second.store.List(ctx, MigrationImportPrefix)
	require.NoError(t, err)
	assert.Len(t, imports, 1, "only one import is written")
	meta, err := second.loadBarrierMeta(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, uint64(3), meta.CurrentVersion, "the copy is imported as one version")
	assert.Equal(t, "kept", retrieveString(t, second, "db"))

	// The first resolution deleted the shared kept copy, so a clean retry
	// finds nothing left to import.
	require.ErrorIs(t, second.ResolveMigrationConflict(ctx, "db", MigrationImport), ErrMigrationConflictNotFound)
	assert.Equal(t, "kept", retrieveString(t, second, "db"), "the retry imports nothing again")
	assert.Empty(t, legacyKeys(t, legacyB))
	conflicts, err := second.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
}

// TestMigrateLegacy_DeleteAfterCompletedMigrationSettlesALaterDifferingCopy
// verifies a delete after a completed migration leaves a tombstone: a later
// node's pre-upgrade copy, differing or the same, is deleted and installs
// nothing, and is not reported as a conflict to import.
func TestMigrateLegacy_DeleteAfterCompletedMigrationSettlesALaterDifferingCopy(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name          string
		value, before string
	}{
		{name: "differing copy", value: "kept", before: "kept-old"},
		{name: "same copy", value: "v2", before: "v1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := newHomeStore(t)
			legacyA := seal.NewMemoryBackend()
			legacyB := newLegacyBarrier(t)
			writeLegacy(t, legacyA, "db", "v2", "v1", nil)
			writeLegacy(t, legacyB, "db", tc.value, tc.before, nil)
			nodeA := newMigratingService(t, legacyA)
			require.NoError(t, nodeA.BindStore(ctx, home))
			claim, ok, err := nodeA.loadClaim(ctx, MigrationClaimPrefix+"db")
			require.NoError(t, err)
			require.True(t, ok)
			require.True(t, claim.Complete, "node A's migration completed its claim")
			require.NoError(t, nodeA.DeleteCredential(ctx, "db"))

			parent := newUnboundServiceWith(t)
			nodeB, err := parent.ForTenant(ctx, "tenant-a", home, legacyB)
			require.NoError(t, err)
			conflicts, err := nodeB.ListMigrationConflicts(ctx)
			require.NoError(t, err)
			assert.Empty(t, conflicts, "a copy older than the delete is settled, not a conflict")
			assert.Empty(t, legacyKeys(t, legacyB), "node B's pre-upgrade copy is deleted")
			_, err = nodeB.retrieveBytes(ctx, "db")
			assert.ErrorIs(t, err, ErrCredentialNotFound, "the deleted credential stays absent")
		})
	}
}

// TestResolveMigrationConflict_Discard verifies discarding deletes the kept
// copy, leaves the replicated record and audits every dropped record.
func TestResolveMigrationConflict_Discard(t *testing.T) {
	ctx := context.Background()
	al := &fakeAuditLogger{}
	nodeB, legacyB := conflictedNode(t, WithAuditLogger(al))

	require.NoError(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationDiscard))

	assert.Equal(t, "v2", retrieveString(t, nodeB, "db"))
	assert.Empty(t, legacyKeys(t, legacyB))
	ev, ok := al.findByAction("migrate_resolve")
	require.True(t, ok)
	assert.Equal(t, "discard", ev.Attributes["resolution"])
	assert.Equal(t, []string{metaSuffix, versionPrefix + "1", "current"}, ev.Attributes["dropped_records"])
	assert.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationDiscard), ErrMigrationConflictNotFound)
}

// TestMigrateLegacy_NamesContainingHashKeepTheirConflicts verifies a legacy
// credential whose name holds a '#' migrates, conflicts and resolves under
// its own name: "db#prod" is not a record of "db", and "#lead" is not a
// record of the empty name. A "db" with its own metadata and version beside
// "db#prod" stays a second credential.
func TestMigrateLegacy_NamesContainingHashKeepTheirConflicts(t *testing.T) {
	ctx := context.Background()
	for _, how := range []MigrationResolution{MigrationImport, MigrationDiscard} {
		t.Run(string(how), func(t *testing.T) {
			legacyA, legacyB, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend(), seal.NewMemoryBackend()
			for _, name := range []string{"db#prod", "#lead"} {
				writeLegacy(t, legacyA, name, name+"-v2", name+"-v1", nil)
				writeLegacy(t, legacyB, name, name+"-kept", name+"-kept-old", nil)
			}
			require.NoError(t, newMigratingService(t, legacyA).BindStore(ctx, shared))
			nodeB := newMigratingService(t, legacyB)
			require.NoError(t, nodeB.BindStore(ctx, shared))

			conflicts, err := nodeB.ListMigrationConflicts(ctx)
			require.NoError(t, err)
			names := make([]string, 0, len(conflicts))
			for _, c := range conflicts {
				names = append(names, c.Name)
			}
			sort.Strings(names)
			require.Equal(t, []string{"#lead", "db#prod"}, names)

			for _, name := range names {
				require.NoError(t, nodeB.ResolveMigrationConflict(ctx, name, how))
				want := name + "-v2"
				if how == MigrationImport {
					want = name + "-kept"
					assert.Equal(t, name+"-v2", versionString(t, nodeB, name, 2), "the replaced version is retained")
				}
				assert.Equal(t, want, retrieveString(t, nodeB, name))
				assert.Equal(t, name+"-v1", versionString(t, nodeB, name, 1))
				assert.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, name, how), ErrMigrationConflictNotFound)
			}
			assert.Empty(t, legacyKeys(t, legacyB))
			conflicts, err = nodeB.ListMigrationConflicts(ctx)
			require.NoError(t, err)
			assert.Empty(t, conflicts)
		})
	}

	t.Run("a credential beside one whose name extends it", func(t *testing.T) {
		legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
		writeLegacy(t, legacy, "db", "db-v2", "db-v1", nil)
		writeLegacy(t, legacy, "db#prod", "prod-v2", "prod-v1", nil)
		svc := newMigratingService(t, legacy)
		require.NoError(t, svc.BindStore(ctx, shared))

		conflicts, err := svc.ListMigrationConflicts(ctx)
		require.NoError(t, err)
		assert.Empty(t, conflicts)
		assert.Empty(t, legacyKeys(t, legacy))
		names, err := svc.ListCredentials(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{"db", "db#prod"}, names)
		assert.Equal(t, "db-v2", retrieveString(t, svc, "db"))
		assert.Equal(t, "db-v1", versionString(t, svc, "db", 1))
		assert.Equal(t, "prod-v2", retrieveString(t, svc, "db#prod"))
		assert.Equal(t, "prod-v1", versionString(t, svc, "db#prod", 1))
	})
}

// TestResolveMigrationConflict_Refused verifies an invalid name, an unknown
// resolution and a name with no conflict are refused and keep the copy.
func TestResolveMigrationConflict_Refused(t *testing.T) {
	ctx := context.Background()
	nodeB, legacyB := conflictedNode(t)

	assert.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "", MigrationImport), ErrEmptyCredentialName)
	assert.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", "merge"), ErrInvalidMigrationResolution)
	assert.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "nope", MigrationImport), ErrMigrationConflictNotFound)
	assert.Len(t, legacyKeys(t, legacyB), 3)
}

// TestResolveMigrationConflict_ImportWithoutValue verifies a kept copy with
// no current value cannot be imported and is kept.
func TestResolveMigrationConflict_ImportWithoutValue(t *testing.T) {
	ctx := context.Background()
	nodeB, legacyB := conflictedNode(t)
	require.NoError(t, legacyB.Delete(ctx, legacyCredentialPrefix+"db"))

	assert.ErrorIs(t, nodeB.ResolveMigrationConflict(ctx, "db", MigrationImport), ErrCredentialNotFound)
	assert.Len(t, legacyKeys(t, legacyB), 2)
}

// The old API accepted any non-blank name, so a node may hold credentials
// whose names end like a metadata or version record of another credential.
// Each migrates as itself unless validated metadata accounts for it.
func TestMigrateLegacy_NamesEndingInRecordSuffixesAreCredentials(t *testing.T) {
	ctx := context.Background()

	t.Run("beside an unrotated credential", func(t *testing.T) {
		legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
		own := map[string]string{"db": "db-value", "db#meta": "meta-secret", "db#v1": "v1-secret"}
		for name, value := range own {
			require.NoError(t, legacy.Put(ctx, legacyCredentialPrefix+name, []byte(value)))
		}
		svc := newMigratingService(t, legacy)
		require.NoError(t, svc.BindStore(ctx, shared))

		conflicts, err := svc.ListMigrationConflicts(ctx)
		require.NoError(t, err)
		assert.Empty(t, conflicts)
		names, err := svc.ListCredentials(ctx)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"db", "db#meta", "db#v1"}, names)
		for name, value := range own {
			assert.Equal(t, value, retrieveString(t, svc, name), name)
		}
		meta, err := svc.loadBarrierMeta(ctx, "db")
		require.NoError(t, err)
		assert.Zero(t, meta.CurrentVersion)
		assert.Empty(t, meta.History)
		assert.Empty(t, legacyKeys(t, legacy))
	})

	t.Run("beside a rotated credential", func(t *testing.T) {
		legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
		writeLegacy(t, legacy, "db", "v2", "v1", nil)
		require.NoError(t, legacy.Put(ctx, legacyCredentialPrefix+"db#v7", []byte("other")))
		svc := newMigratingService(t, legacy)
		require.NoError(t, svc.BindStore(ctx, shared))

		names, err := svc.ListCredentials(ctx)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"db", "db#v7"}, names)
		assert.Equal(t, "other", retrieveString(t, svc, "db#v7"))
		assert.Equal(t, "v2", retrieveString(t, svc, "db"))
		assert.Equal(t, "v1", versionString(t, svc, "db", 1))
		assert.Empty(t, legacyKeys(t, legacy))
	})
}

// TestMigrateLegacy_NonCanonicalVersionSuffixIsACredential: db#v01 beside a
// rotated db whose version 1 is db#v1 is a credential of its own; only the
// exact decimal form names a version, so neither original is folded into
// the other.
func TestMigrateLegacy_NonCanonicalVersionSuffixIsACredential(t *testing.T) {
	ctx := context.Background()
	legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", nil)
	for _, name := range []string{"db#v01", "db#v+1"} {
		require.NoError(t, legacy.Put(ctx, legacyCredentialPrefix+name, []byte("own-"+name)))
	}
	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared))

	conflicts, err := svc.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	assert.Empty(t, conflicts)
	names, err := svc.ListCredentials(ctx)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"db", "db#v01", "db#v+1"}, names)
	assert.Equal(t, "own-db#v01", retrieveString(t, svc, "db#v01"))
	assert.Equal(t, "own-db#v+1", retrieveString(t, svc, "db#v+1"))
	assert.Equal(t, "v2", retrieveString(t, svc, "db"))
	assert.Equal(t, "v1", versionString(t, svc, "db", 1))
	assert.Empty(t, legacyKeys(t, legacy))
}

// TestMigrateLegacy_MetaWithTrailingDataIsACredential proves a legacy
// "<name>#meta" value that only begins with a metadata document is migrated
// as a credential under its full name, never as <name>'s metadata.
func TestMigrateLegacy_MetaWithTrailingDataIsACredential(t *testing.T) {
	ctx := context.Background()
	for _, value := range []string{`{"current_version":1}secret`, `{"current_version":1}{"current_version":2}`} {
		t.Run(value, func(t *testing.T) {
			legacy, shared := seal.NewMemoryBackend(), seal.NewMemoryBackend()
			own := map[string]string{"foo": "foo-value", "foo#meta": value}
			for name, v := range own {
				require.NoError(t, legacy.Put(ctx, legacyCredentialPrefix+name, []byte(v)))
			}
			svc := newMigratingService(t, legacy)
			require.NoError(t, svc.BindStore(ctx, shared))

			names, err := svc.ListCredentials(ctx)
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{"foo", "foo#meta"}, names)
			for name, v := range own {
				assert.Equal(t, v, retrieveString(t, svc, name), name)
			}
			meta, err := svc.loadBarrierMeta(ctx, "foo")
			require.NoError(t, err)
			assert.Zero(t, meta.CurrentVersion)
			assert.Empty(t, meta.History)
			assert.Empty(t, legacyKeys(t, legacy))
		})
	}
}

// putIfAbsentHookStore calls onPutIfAbsent after each PutIfAbsent the store
// beneath has answered, so a test can place another writer between a
// migration's claim and what the migration does next.
type putIfAbsentHookStore struct {
	Store
	onPutIfAbsent func(key string)
}

func (p *putIfAbsentHookStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	won, err := p.Store.PutIfAbsent(ctx, key, value)
	if p.onPutIfAbsent != nil {
		p.onPutIfAbsent(key)
	}
	return won, err
}

// A service with no legacy copy stores a credential after a migrating node
// claimed the name and before it installed its copy. The stored value is
// kept, nothing of the legacy copy is mixed into it, and the copy is a
// conflict the operator settles.
func TestMigrateLegacy_LiveWriteBetweenClaimAndInstall(t *testing.T) {
	ctx := context.Background()
	legacy, mem := seal.NewMemoryBackend(), seal.NewMemoryBackend()
	writeLegacy(t, legacy, "db", "v2", "v1", testPolicy)
	live := newUnboundService(t)
	require.NoError(t, live.BindStore(ctx, mem))

	fired := false
	shared := &putIfAbsentHookStore{Store: mem}
	shared.onPutIfAbsent = func(key string) {
		if fired || key != MigrationClaimPrefix+"db" {
			return
		}
		fired = true
		require.NoError(t, live.StoreCredential(ctx, "db", []byte("fresh")))
	}
	svc := newMigratingService(t, legacy)
	require.NoError(t, svc.BindStore(ctx, shared))
	require.True(t, fired)

	conflicts, err := svc.ListMigrationConflicts(ctx)
	require.NoError(t, err)
	require.Len(t, conflicts, 1)
	assert.Equal(t, "db", conflicts[0].Name)
	assert.True(t, conflicts[0].Value)
	assert.Equal(t, "fresh", retrieveString(t, svc, "db"), "the value stored meanwhile is kept")
	requireStoreOwnMeta(t, mem, "db")
	_, err = mem.Get(ctx, versionKey("db", 1))
	assert.ErrorIs(t, err, seal.ErrSecretNotFound, "no legacy version is added to the live credential")
	assert.Len(t, legacyKeys(t, legacy), 3, "the legacy copy is kept")
	value, err := legacy.Get(ctx, legacyCredentialPrefix+"db")
	require.NoError(t, err)
	assert.Equal(t, "v2", string(value))

	require.NoError(t, svc.ResolveMigrationConflict(ctx, "db", MigrationImport))
	assert.Equal(t, "v2", retrieveString(t, svc, "db"))
	assert.Equal(t, "fresh", versionString(t, svc, "db", 1))
	assert.Empty(t, legacyKeys(t, legacy))
}
