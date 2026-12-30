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

package service

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// errProposeTimeout stands in for a propose whose outcome is unknown: the
// caller's deadline passed, and the command may still be applied.
var errProposeTimeout = errors.New("quicraft: timeout")

// unknownOutcomeKV is a ReclaimKV whose claim of the drop-fence marker
// fails with errProposeTimeout. With landed set the claim IS applied before
// the error returns -- a propose that timed out at the caller and committed
// anyway -- otherwise it never reaches the store. A release (any swap to the
// tombstone) is recorded with the context it ran under, and fails with
// releaseErr when that is set.
type unknownOutcomeKV struct {
	*memoryKVSvc
	failPutIfAbsent bool
	failClaimSwap   bool
	landed          bool
	releaseErr      error

	releases        int
	releaseCtxError error
}

func (k *unknownOutcomeKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if !k.failPutIfAbsent {
		return k.memoryKVSvc.PutIfAbsent(ctx, key, value)
	}
	if k.landed {
		if _, err := k.memoryKVSvc.PutIfAbsent(context.Background(), key, value); err != nil {
			return false, err
		}
	}
	return false, errProposeTimeout
}

func (k *unknownOutcomeKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if bytes.Equal(next, dropFenceTombstone) {
		k.releases++
		k.releaseCtxError = ctx.Err()
		if k.releaseErr != nil {
			return false, k.releaseErr
		}
		return k.memoryKVSvc.CompareAndSwap(ctx, key, expected, next)
	}
	if !k.failClaimSwap {
		return k.memoryKVSvc.CompareAndSwap(ctx, key, expected, next)
	}
	if k.landed {
		if _, err := k.memoryKVSvc.CompareAndSwap(context.Background(), key, expected, next); err != nil {
			return false, err
		}
	}
	return false, errProposeTimeout
}

// expiredContext returns a context whose deadline has already passed, the
// state a create's context is in when its claim times out.
func expiredContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// assertMarker fails unless the drop-fence marker of acme/orders holds want.
func assertMarker(t *testing.T, kv *memoryKVSvc, want []byte) {
	t.Helper()
	assertMarkerAt(t, kv, DropFenceKey("acme", "orders"), want)
}

// assertMarkerAt fails unless the drop-fence marker at key holds want.
func assertMarkerAt(t *testing.T, kv *memoryKVSvc, key string, want []byte) {
	t.Helper()
	got, err := kv.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get marker: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("marker = %q, want %q", got, want)
	}
}

// TestUnfence_TimedOutClaimThatLandsIsReleased: a create's claim of the
// marker times out but is applied anyway. The create reports the timeout,
// and the marker is back at the tombstone rather than holding an
// incarnation no catalog entry names -- so the retried create, with a new
// incarnation, claims it instead of being refused as existing elsewhere.
func TestUnfence_TimedOutClaimThatLandsIsReleased(t *testing.T) {
	cases := map[string]struct {
		dropped bool // the name was dropped before: the claim swaps the tombstone
	}{
		"claim from absent":    {dropped: false},
		"claim from tombstone": {dropped: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			kv := &unknownOutcomeKV{memoryKVSvc: newMemoryKVSvc(), landed: true}
			svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})
			if tc.dropped {
				// The dropped database held the marker as its incarnation,
				// and its drop fenced that incarnation.
				if err := svc.UnfenceDatabaseKeyspace(context.Background(), "acme", "orders", "dropped-incarnation", ""); err != nil {
					t.Fatalf("UnfenceDatabaseKeyspace: %v", err)
				}
				if err := svc.FenceDatabaseKeyspace(context.Background(), "acme", "orders", "dropped-incarnation", ""); err != nil {
					t.Fatalf("FenceDatabaseKeyspace: %v", err)
				}
				assertMarker(t, kv.memoryKVSvc, dropFenceTombstone)
				// The drop's fence swapped to the tombstone too; count only
				// the releases of the create under test.
				kv.releases, kv.releaseCtxError = 0, nil
				kv.failClaimSwap = true
			} else {
				kv.failPutIfAbsent = true
			}

			err := svc.UnfenceDatabaseKeyspace(expiredContext(t), "acme", "orders", "first-incarnation", "")
			var fence *DropFenceError
			if !errors.As(err, &fence) || fence.Op != "mark live" {
				t.Fatalf("err = %v, want a mark-live *DropFenceError", err)
			}
			if !errors.Is(err, errProposeTimeout) {
				t.Fatalf("err = %v, want the propose timeout as its cause", err)
			}
			if kv.releases != 1 || kv.releaseCtxError != nil {
				t.Fatalf("releases = %d under ctx error %v, want one under a live context", kv.releases, kv.releaseCtxError)
			}
			assertMarker(t, kv.memoryKVSvc, dropFenceTombstone)

			kv.failPutIfAbsent, kv.failClaimSwap = false, false
			if err := svc.UnfenceDatabaseKeyspace(context.Background(), "acme", "orders", "retry-incarnation", ""); err != nil {
				t.Fatalf("the retried create must claim the released marker: %v", err)
			}
			assertMarker(t, kv.memoryKVSvc, []byte("retry-incarnation"))
		})
	}
}

// TestUnfence_TimedOutClaimThatNeverLandsLeavesTheMarker: the release only
// swaps out the create's own incarnation, so a claim that never reached the
// store leaves the marker exactly as it was.
func TestUnfence_TimedOutClaimThatNeverLandsLeavesTheMarker(t *testing.T) {
	kv := &unknownOutcomeKV{memoryKVSvc: newMemoryKVSvc(), failPutIfAbsent: true}
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})

	err := svc.UnfenceDatabaseKeyspace(expiredContext(t), "acme", "orders", "first-incarnation", "")
	if !errors.Is(err, errProposeTimeout) {
		t.Fatalf("err = %v, want the propose timeout", err)
	}
	if _, gerr := kv.memoryKVSvc.Get(context.Background(), DropFenceKey("acme", "orders")); gerr == nil {
		t.Fatal("a claim that never landed must leave the marker absent")
	}
	kv.failPutIfAbsent = false
	if err := svc.UnfenceDatabaseKeyspace(context.Background(), "acme", "orders", "retry-incarnation", ""); err != nil {
		t.Fatalf("retried create: %v", err)
	}
	assertMarker(t, kv.memoryKVSvc, []byte("retry-incarnation"))
}

// TestUnfence_FailedReleaseIsReported: when the release fails too, the
// error names both failures and still unwraps to the claim's, so the create
// is classified by the timeout and the operator is told the marker may be
// left holding the incarnation.
func TestUnfence_FailedReleaseIsReported(t *testing.T) {
	releaseErr := errors.New("release refused")
	kv := &unknownOutcomeKV{memoryKVSvc: newMemoryKVSvc(), failPutIfAbsent: true, landed: true, releaseErr: releaseErr}
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})

	err := svc.UnfenceDatabaseKeyspace(context.Background(), "acme", "orders", "first-incarnation", "")
	var release *MarkerReleaseError
	if !errors.As(err, &release) {
		t.Fatalf("err = %v, want *MarkerReleaseError", err)
	}
	if release.Key != DropFenceKey("acme", "orders") || !errors.Is(release.ReleaseErr, releaseErr) {
		t.Fatalf("release error = %+v", release)
	}
	if !errors.Is(err, errProposeTimeout) {
		t.Fatalf("err = %v, want it to unwrap to the claim's timeout", err)
	}
	for _, part := range []string{errProposeTimeout.Error(), releaseErr.Error()} {
		if !strings.Contains(err.Error(), part) {
			t.Fatalf("Error() = %q, want it to name %q", err.Error(), part)
		}
	}
	var exists *database.AlreadyExistsError
	if errors.As(err, &exists) {
		t.Fatal("a failed release is not an already-exists refusal")
	}
}

// A barrier tenant's create marks the home-group log marker live before the
// system store's data marker. When that second claim fails, the create is
// undone, so the log marker it claimed goes back to what it held: a live
// marker under an incarnation no catalog holds would refuse every later
// create of the name.
func TestUnfence_FailedDataClaimReleasesTheLogMarker(t *testing.T) {
	ctx := context.Background()
	key := DropFenceKey("acme", "ledger")
	for _, tc := range []struct {
		name  string
		prior []byte // the home marker before the create; nil = absent
	}{
		{name: "fresh name", prior: nil},
		{name: "after a drop", prior: dropFenceTombstone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := newMemoryKVSvc()
			systemMem := newMemoryKVSvc()
			if tc.prior != nil {
				for _, kv := range []*memoryKVSvc{home, systemMem} {
					if err := kv.Put(ctx, key, tc.prior); err != nil {
						t.Fatalf("seed marker: %v", err)
					}
				}
			}
			system := &unknownOutcomeKV{memoryKVSvc: systemMem, failPutIfAbsent: true, failClaimSwap: true}
			svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
			svc.SetStoreResolver(&fixedStoreResolver{logKV: home})

			err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "ledger", "inc-a", "")
			if !errors.Is(err, errProposeTimeout) {
				t.Fatalf("err = %v, want the system claim's timeout", err)
			}
			var release *MarkerReleaseError
			if errors.As(err, &release) {
				t.Fatalf("err = %v, want no failed release", err)
			}
			if tc.prior == nil {
				_, present, readErr := readMarker(ctx, home, key)
				if readErr != nil {
					t.Fatalf("read home marker: %v", readErr)
				}
				if present {
					t.Fatal("the home-group log marker must be absent again")
				}
			} else {
				assertMarkerAt(t, home, key, tc.prior)
			}

			system.failPutIfAbsent = false
			system.failClaimSwap = false
			if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "ledger", "inc-b", ""); err != nil {
				t.Fatalf("retry: %v", err)
			}
			assertMarkerAt(t, home, key, []byte("inc-b"))
			assertMarkerAt(t, systemMem, key, []byte("inc-b"))
		})
	}

	t.Run("a log marker already live for the incarnation is left", func(t *testing.T) {
		home := newMemoryKVSvc()
		if err := home.Put(ctx, key, []byte("inc-a")); err != nil {
			t.Fatalf("seed marker: %v", err)
		}
		system := &unknownOutcomeKV{memoryKVSvc: newMemoryKVSvc(), failPutIfAbsent: true}
		svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
		svc.SetStoreResolver(&fixedStoreResolver{logKV: home})

		if err := svc.UnfenceDatabaseKeyspace(ctx, "acme", "ledger", "inc-a", ""); err == nil {
			t.Fatal("want the system claim's failure")
		}
		assertMarkerAt(t, home, key, []byte("inc-a"))
	})
}

// TestUnfence_PerDatabaseTimedOutClaimThatLandsIsReleased pins the release
// on the path of a database with a store of its own: its incarnation is
// claimed on the marker in the store its namespaced keyspace is reclaimed
// from, and a claim there that times out yet lands is released the same way.
func TestUnfence_PerDatabaseTimedOutClaimThatLandsIsReleased(t *testing.T) {
	kv := &unknownOutcomeKV{memoryKVSvc: newMemoryKVSvc(), failPutIfAbsent: true, landed: true}
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})
	svc.SetStoreResolver(&dedicatedRaftResolver{shard: newMemoryKVSvc()})

	err := svc.UnfenceDatabaseKeyspace(expiredContext(t), "acme", "orders", "first-incarnation", "")
	var fence *DropFenceError
	if !errors.As(err, &fence) || fence.Op != "mark live" {
		t.Fatalf("err = %v, want a mark-live *DropFenceError", err)
	}
	if !errors.Is(err, errProposeTimeout) {
		t.Fatalf("err = %v, want the propose timeout as its cause", err)
	}
	if kv.releases != 1 || kv.releaseCtxError != nil {
		t.Fatalf("releases = %d under ctx error %v, want one under a live context", kv.releases, kv.releaseCtxError)
	}
	assertMarker(t, kv.memoryKVSvc, dropFenceTombstone)

	kv.failPutIfAbsent = false
	if err := svc.UnfenceDatabaseKeyspace(context.Background(), "acme", "orders", "retry-incarnation", ""); err != nil {
		t.Fatalf("the retried create must claim the released marker: %v", err)
	}
	assertMarker(t, kv.memoryKVSvc, []byte("retry-incarnation"))
}

// TestDatabaseCreate_TimedOutMarkLiveLeavesNoHalfState drives the whole
// create stack -- DatabaseService, database.Manager, the keyspace reclaimer
// -- through a mark-live propose that times out at the caller and commits
// anyway. The create fails with the timeout as its cause, the catalog does
// not hold the name, and the drop fence is the tombstone, not an orphaned
// incarnation: the two agree that no database exists, and a retried create
// succeeds and marks its own incarnation live.
func TestDatabaseCreate_TimedOutMarkLiveLeavesNoHalfState(t *testing.T) {
	kv := &unknownOutcomeKV{memoryKVSvc: newMemoryKVSvc(), failPutIfAbsent: true, landed: true}
	mgr := databasetest.NewManager(nil, t.TempDir())
	mgr.SetKeyspaceReclaimer(NewKeyspaceReclaimService(ReclaimTarget{KV: kv}))
	t.Cleanup(func() { _ = mgr.Close() })
	svc := NewDatabaseService(mgr)
	cfg := database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory}
	key := DropFenceKey(cfg.TenantID, cfg.Name)

	_, err := svc.Create(cfg)
	if !errors.Is(err, errProposeTimeout) {
		t.Fatalf("err = %v, want the mark-live timeout as its cause", err)
	}
	if _, gerr := mgr.Get(cfg.Name); gerr == nil {
		t.Fatal("a failed create must not leave the name in the catalog")
	}
	assertMarkerAt(t, kv.memoryKVSvc, key, dropFenceTombstone)

	kv.failPutIfAbsent = false
	if _, err := svc.Create(cfg); err != nil {
		t.Fatalf("the retried create must succeed: %v", err)
	}
	db, err := mgr.Get(cfg.Name)
	if err != nil {
		t.Fatalf("Get after the retried create: %v", err)
	}
	assertMarkerAt(t, kv.memoryKVSvc, key, []byte(db.Incarnation()))
}

// memoryCompactionTable is an in-memory CompactionStateStore.
type memoryCompactionTable struct {
	mu        sync.Mutex
	states    map[string]*compaction.State
	noHistory bool
	readErr   error
	cleared   []string
}

var (
	_ CompactionStateStore    = (*memoryCompactionTable)(nil)
	_ RevisionHistoryReporter = (*memoryCompactionTable)(nil)
)

func newMemoryCompactionTable() *memoryCompactionTable {
	return &memoryCompactionTable{states: make(map[string]*compaction.State)}
}

func (m *memoryCompactionTable) KeepsRevisionHistory() bool { return !m.noHistory }

func (m *memoryCompactionTable) SetCompactionPolicy(_ context.Context, scope string, b compaction.Binding) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// As the state machine does: an off policy removes the record.
	if !b.Policy.Enabled() {
		delete(m.states, scope)
		return nil
	}
	st := m.states[scope]
	if st == nil {
		st = &compaction.State{}
	}
	st.Bind(b)
	m.states[scope] = st
	return nil
}

func (m *memoryCompactionTable) ClearCompactionState(_ context.Context, scope string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.states, scope)
	m.cleared = append(m.cleared, scope)
	return nil
}

func (m *memoryCompactionTable) RecordCompactionSample(_ context.Context, scope string, at time.Time, revision int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if st := m.states[scope]; st != nil {
		st.Record(at.UnixNano(), revision)
	}
	return nil
}

func (m *memoryCompactionTable) CompactionState(_ context.Context, scope string) (*compaction.State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.readErr != nil {
		return nil, m.readErr
	}
	return m.states[scope], nil
}

func (m *memoryCompactionTable) CompactionStates(context.Context) (map[string]*compaction.State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.readErr != nil {
		return nil, m.readErr
	}
	out := make(map[string]*compaction.State, len(m.states))
	for k, v := range m.states {
		out[k] = v
	}
	return out, nil
}

// TestKeyspaceReclaim_DropClearsTheDatabasesCompactionRecord: dropping a
// database removes its compaction record from its store, and no other
// database's -- so a database created again under the name starts with no
// policy and no samples.
func TestKeyspaceReclaim_DropClearsTheDatabasesCompactionRecord(t *testing.T) {
	ctx := context.Background()
	table := newMemoryCompactionTable()
	reports := tenant.ComposeNamespace("acme", "reports")
	other := tenant.ComposeNamespace("acme", "other")
	policy := &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 5}
	_ = table.SetCompactionPolicy(ctx, reports, compaction.Binding{Policy: policy, Tenant: "acme", Database: "reports"})
	_ = table.SetCompactionPolicy(ctx, other, compaction.Binding{Policy: policy, Tenant: "acme", Database: "other"})

	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: populatedStore(), Compaction: table})
	if err := fenceThenReclaim(ctx, svc, "acme", "reports", ""); err != nil {
		t.Fatalf("ReclaimDatabaseKeyspace: %v", err)
	}
	if st, _ := table.CompactionState(ctx, reports); st != nil {
		t.Fatalf("the dropped database's compaction record survived: %+v", st)
	}
	if st, _ := table.CompactionState(ctx, other); st == nil {
		t.Fatal("another database's compaction record was cleared")
	}
	// Idempotent: a re-issued drop finds nothing and proposes nothing.
	before := len(table.cleared)
	if err := fenceThenReclaim(ctx, svc, "acme", "reports", ""); err != nil || len(table.cleared) != before {
		t.Fatalf("a re-issued drop = %v, cleared %v", err, table.cleared)
	}
}

// TestKeyspaceReclaim_DropClearsOnlyItsOwnIncarnationsRecord: the record a
// drop clears is the one the dropped incarnation set. A record under the
// same name bound to another incarnation -- one a database created again
// under the name wrote, which a re-issued drop of the old incarnation must
// not take from it -- survives.
func TestKeyspaceReclaim_DropClearsOnlyItsOwnIncarnationsRecord(t *testing.T) {
	ctx := context.Background()
	table := newMemoryCompactionTable()
	reports := tenant.ComposeNamespace("acme", "reports")
	policy := &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 5}
	_ = table.SetCompactionPolicy(ctx, reports, compaction.Binding{Policy: policy, Tenant: "acme", Database: "reports", Incarnation: "new"})

	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: populatedStore(), Compaction: table})
	// The name is fenced, so the store admits both reclamations; the
	// record's own incarnation is what keeps the old one off the new record.
	if err := svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "", ""); err != nil {
		t.Fatalf("FenceDatabaseKeyspace: %v", err)
	}
	if err := svc.ReclaimDatabaseKeyspace(ctx, "acme", "reports", "old", ""); err != nil {
		t.Fatalf("ReclaimDatabaseKeyspace(old): %v", err)
	}
	if st, _ := table.CompactionState(ctx, reports); st == nil || st.Incarnation != "new" {
		t.Fatalf("a drop of the old incarnation cleared the new incarnation's record: %+v", st)
	}

	if err := svc.ReclaimDatabaseKeyspace(ctx, "acme", "reports", "new", ""); err != nil {
		t.Fatalf("ReclaimDatabaseKeyspace(new): %v", err)
	}
	if st, _ := table.CompactionState(ctx, reports); st != nil {
		t.Fatalf("a drop of the record's own incarnation left it: %+v", st)
	}
}

// TestKeyspaceReclaim_TenantTeardownClearsItsCompactionRecords: removing a
// tenant clears every compaction record its databases own, and no other
// tenant's.
func TestKeyspaceReclaim_TenantTeardownClearsItsCompactionRecords(t *testing.T) {
	ctx := context.Background()
	table := newMemoryCompactionTable()
	policy := &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 5}
	for _, db := range []string{"a", "b"} {
		_ = table.SetCompactionPolicy(ctx, tenant.ComposeNamespace("acme", db), compaction.Binding{Policy: policy, Tenant: "acme", Database: db})
	}
	_ = table.SetCompactionPolicy(ctx, tenant.ComposeNamespace("beta", "a"), compaction.Binding{Policy: policy, Tenant: "beta", Database: "a"})
	_ = table.SetCompactionPolicy(ctx, compaction.NodeScope, compaction.Binding{Policy: policy})

	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: populatedStore(), Compaction: table})
	if err := svc.ReclaimTenantKeyspace(ctx, "acme"); err != nil {
		t.Fatalf("ReclaimTenantKeyspace: %v", err)
	}
	states, _ := table.CompactionStates(ctx)
	if len(states) != 2 || states[tenant.ComposeNamespace("beta", "a")] == nil || states[compaction.NodeScope] == nil {
		t.Fatalf("records after removing acme = %v, want beta's and the node keyspace's", states)
	}
}

// TestKeyspaceReclaim_CompactionRecordSkipsAStoreWithoutHistory: a store that
// keeps no MVCC history holds no compaction table, so the drop does not read
// or write one; a store that cannot be read fails the drop, typed.
func TestKeyspaceReclaim_CompactionRecordSkipsAStoreWithoutHistory(t *testing.T) {
	ctx := context.Background()
	table := newMemoryCompactionTable()
	table.noHistory = true
	table.readErr = errors.New("would fail if read")
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: populatedStore(), Compaction: table})
	if err := fenceThenReclaim(ctx, svc, "acme", "reports", ""); err != nil {
		t.Fatalf("a store without history = %v", err)
	}

	broken := newMemoryCompactionTable()
	broken.readErr = errors.New("unavailable")
	svc = NewKeyspaceReclaimService(ReclaimTarget{KV: populatedStore(), Compaction: broken})
	var rce *ReclaimCompactionError
	if err := fenceThenReclaim(ctx, svc, "acme", "reports", ""); !errors.As(err, &rce) || rce.Error() == "" || rce.Unwrap() == nil {
		t.Fatalf("an unreadable store = %v, want *ReclaimCompactionError", err)
	}
	if err := svc.ReclaimTenantKeyspace(ctx, "acme"); !errors.As(err, &rce) {
		t.Fatalf("tenant teardown over an unreadable store = %v", err)
	}
}

// Drops of one database overlapping across nodes: drop A fenced and failed,
// drop B took its claim over and re-fenced, and A's rollback reaches the
// store only then. The rollback must be refused by the store, where the two
// drops' writes are ordered, and leave B's fence -- and B's reclamation --
// intact (go-qrdb#893).
func TestKeyspaceReclaim_RollbackAfterTakeoverKeepsTheTakeoversFence(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace("acme", "reports")
	kv := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})
	key := DropFenceKey("acme", "reports")

	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", ""), "the create")
	require.NoError(t, kv.Put(ctx, ns+"k", []byte("v")))
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), "drop A fences")
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-b"), "drop B takes it over")

	var superseded *database.DropSupersededError
	require.ErrorAs(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), &superseded,
		"drop A's rollback must not clear the fence drop B is reclaiming under")
	marker, err := kv.Get(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, dropFenceTombstoneFor("claim-b"), marker)

	require.ErrorAs(t, svc.ReclaimDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), &superseded,
		"a drop taken over deletes nothing")
	_, err = kv.Get(ctx, ns+"k")
	require.NoError(t, err)
	require.NoError(t, svc.ReclaimDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-b"), "drop B finishes")
	_, err = kv.Get(ctx, ns+"k")
	var notFound *KeyNotFoundError
	assert.ErrorAs(t, err, &notFound)
}

// The other order: drop A's rollback lands first, then drop B fences. B's
// fence is a takeover of a live marker and lands; A's rollback is idempotent
// for A's own claim and no longer clears anything once B has fenced.
func TestKeyspaceReclaim_TakeoverAfterRollbackFencesAgain(t *testing.T) {
	ctx := context.Background()
	kv := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})
	key := DropFenceKey("acme", "reports")

	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", ""))
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"))
	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), "drop A rolls back")
	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), "a retried rollback is idempotent")
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-b"), "drop B fences")

	var superseded *database.DropSupersededError
	require.ErrorAs(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), &superseded)
	marker, err := kv.Get(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, dropFenceTombstoneFor("claim-b"), marker)
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-b"), "a retried fence is idempotent")
}

// A dedicated-raft database's rollback clears two markers, the one in its own
// shard and the one in the store its keyspace is reclaimed from. A takeover
// re-stamps both, and the rollback clears neither.
func TestKeyspaceReclaim_DedicatedRollbackAfterTakeoverKeepsBothFences(t *testing.T) {
	ctx := context.Background()
	system := newMemoryKVSvc()
	shard := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: system})
	svc.SetStoreResolver(&dedicatedRaftResolver{shard: shard})
	key := DropFenceKey("acme", "reports")

	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", ""))
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"))
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-b"))

	var superseded *database.DropSupersededError
	require.ErrorAs(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"), &superseded)
	for name, kv := range map[string]*memoryKVSvc{"system": system, "shard": shard} {
		marker, err := kv.Get(ctx, key)
		require.NoError(t, err, name)
		assert.Equal(t, dropFenceTombstoneFor("claim-b"), marker, name)
	}

	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-b"), "drop B may roll back")
	_, err := shard.Get(ctx, key)
	var notFound *KeyNotFoundError
	assert.ErrorAs(t, err, &notFound, "the shard is live while its marker is absent")
	marker, err := system.Get(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "inc-a", string(marker))
}

// A create claims the marker out of any drop's tombstone: the catalog, not
// the store, refuses a create while a drop is in flight.
func TestKeyspaceReclaim_CreateClaimsAnyDropsTombstone(t *testing.T) {
	ctx := context.Background()
	kv := newMemoryKVSvc()
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: kv})

	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", ""))
	require.NoError(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"))
	require.NoError(t, svc.ReclaimDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-a"))
	require.NoError(t, svc.UnfenceDatabaseKeyspace(ctx, "acme", "reports", "inc-b", ""), "the successor's create")
	marker, err := kv.Get(ctx, DropFenceKey("acme", "reports"))
	require.NoError(t, err)
	assert.Equal(t, "inc-b", string(marker))

	var superseded *database.DropSupersededError
	require.ErrorAs(t, svc.FenceDatabaseKeyspace(ctx, "acme", "reports", "inc-a", "claim-c"), &superseded,
		"a fence of the dropped incarnation must not tombstone the successor")
}

func TestDropFenceTombstoneFor(t *testing.T) {
	assert.Equal(t, dropFenceTombstone, dropFenceTombstoneFor(""))
	stamped := dropFenceTombstoneFor("claim-a")
	assert.True(t, isDropFenceTombstone(stamped))
	assert.NotEqual(t, stamped, dropFenceTombstoneFor("claim-b"))
	assert.False(t, isDropFenceTombstone([]byte("inc-a")))
	assert.False(t, isDropFenceTombstone(nil))
}
