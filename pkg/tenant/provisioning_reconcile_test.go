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

package tenant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// errCrashBeforeBind stands for the node stopping between the tenant
// record's commit and its first admin's bind.
var errCrashBeforeBind = errors.New("test: node stopped before the bind")

// provisioningFixture is one tenant service under test, with its tombstone
// reader and the isolation its creates use.
type provisioningFixture struct {
	name      string
	isolation IsolationType
	new       func(t *testing.T) (TenantServicer, tombstoneReader)
}

// provisioningFixtures covers the barrier-backed service with a prefix
// tenant (standalone), the same service with a raft-isolated tenant on the
// raft harness of the slice-1 raft test, and the no-seal KV service. Each
// keeps an undone id retired: the undo gate is active and a second node has
// not acknowledged the cleanup.
func provisioningFixtures() []provisioningFixture {
	return []provisioningFixture{
		{name: "standalone", isolation: IsolationPrefix, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
			store := seal.NewMemoryBackend()
			svc := undoneService(t, store, "node-a")
			WithUndoCleanupRoster(rosterOf("node-a", "node-b"))(svc)
			return svc, store.Get
		}},
		{name: "raft", isolation: IsolationRaft, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
			svc, _ := newRaftService(t)
			WithTenantUndoGate(undoActive)(svc)
			WithNodeID("node-a")(svc)
			WithUndoCleanupRoster(rosterOf("node-a", "node-b"))(svc)
			return svc, svc.store.Get
		}},
		{name: "kv", isolation: IsolationPrefix, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
			store := kvstore.NewMemoryKVStore()
			svc, err := NewKVTenantService(store, testLogger())
			require.NoError(t, err)
			svc.(interface{ SetTenantUndoGate(func() error) }).SetTenantUndoGate(undoActive)
			return svc, store.Get
		}},
	}
}

// provisioningReconciler is the reconcile both services implement.
type provisioningReconciler interface {
	provisioningRecords
	ReconcileProvisioning(ctx context.Context) ([]string, error)
}

// fakeProvisioningRecords is a provisioningRecords over a fixed list: each
// record reads back as listed, and undo answers its undo.
type fakeProvisioningRecords struct {
	infos   []TenantInfo
	listErr error
	undo    func(id string) error
}

func (f *fakeProvisioningRecords) ListTenants(context.Context) ([]TenantInfo, error) {
	return f.infos, f.listErr
}

func (f *fakeProvisioningRecords) readTenantRecord(_ context.Context, id string) ([]byte, *TenantInfo, error) {
	for i := range f.infos {
		if f.infos[i].ID == id {
			return []byte(id), &f.infos[i], nil
		}
	}
	return nil, nil, ErrTenantNotFound
}

func (f *fakeProvisioningRecords) undoSelected(_ context.Context, id string, _ []byte) error {
	return f.undo(id)
}

// crashBeforeBind runs a create whose node stops after the record committed
// and before the bind finished: the binder panics, so neither the
// activation nor the bind-failure undo runs, exactly as when the process
// dies there. It returns what the binder saw stored for the tenant. opts are
// the create's other options.
func crashBeforeBind(t *testing.T, svc TenantServicer, id string, isolation IsolationType, opts ...CreateTenantOption) (seen *TenantInfo) {
	t.Helper()
	binder := FirstAdminBinderFunc(func(ctx context.Context, info *TenantInfo) error {
		stored, err := svc.GetTenant(ctx, info.ID)
		require.NoError(t, err)
		seen = stored
		panic(errCrashBeforeBind)
	})
	func() {
		defer func() {
			r := recover()
			require.Equal(t, errCrashBeforeBind, r, "the create did not reach its bind")
		}()
		_, _ = svc.CreateTenant(context.Background(), id, "Crashed "+id, isolation, append(opts, WithFirstAdmin(binder))...)
	}()
	return seen
}

func TestCreateTenant_BindSuccessActivates(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			var during Status
			binder := FirstAdminBinderFunc(func(bctx context.Context, info *TenantInfo) error {
				stored, err := svc.GetTenant(bctx, info.ID)
				if err != nil {
					return err
				}
				during = stored.Status
				return nil
			})

			info, err := svc.CreateTenant(ctx, "acme", "Acme", fx.isolation, WithFirstAdmin(binder))
			require.NoError(t, err)
			assert.Equal(t, StatusProvisioning, during, "status between commit and bind")
			assert.Equal(t, StatusActive, info.Status, "status CreateTenant returned")
			stored, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)
			assert.Equal(t, StatusActive, stored.Status, "stored status after the bind")
		})
	}
}

func TestCreateTenant_CrashBeforeBind_ReconcileUndoes(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, readTombstone := fx.new(t)
			ctx := context.Background()

			seen := crashBeforeBind(t, svc, "acme", fx.isolation)
			require.NotNil(t, seen)
			assert.Equal(t, StatusProvisioning, seen.Status, "status the binder saw")
			left, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err, "the crashed create left no record")
			require.Equal(t, StatusProvisioning, left.Status, "a crashed create left the tenant usable")

			r := svc.(provisioningReconciler)
			later := left.CreatedAt.Add(ProvisioningReconcileAge + time.Minute)
			undone, err := reconcileProvisioning(ctx, testLogger(), r, later)
			require.NoError(t, err)
			assert.Equal(t, []string{"acme"}, undone)

			_, err = svc.GetTenant(ctx, "acme")
			assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after the reconcile")
			assert.True(t, mustReadTombstone(t, readTombstone, "acme").Undone(), "the undone id carries no undone tombstone")
			_, err = svc.CreateTenant(ctx, "acme", "Acme", fx.isolation, testFirstAdmin())
			var pending *TenantUndoPendingError
			assert.True(t, errors.As(err, &pending), "re-create of the undone id before every ack = %v", err)
		})
	}
}

// The pass reports a tenant that carries a provision fence and goes on to
// undo the others.
func TestReconcileProvisioning_RefusesFencedTenantAndReportsIt(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		ctx := context.Background()
		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		before := h.snapshot(t)
		crashBeforeBind(t, h.svc, "plain", h.isolation)

		r := h.svc.(provisioningReconciler)
		later := time.Now().Add(ProvisioningReconcileAge + time.Minute)
		undone, err := reconcileProvisioning(ctx, testLogger(), r, later)
		assert.Equal(t, []string{"plain"}, undone)
		var failed *ProvisioningReconcileError
		require.ErrorAs(t, err, &failed)
		require.Len(t, failed.Failed, 1)
		requireCleanupRefused(t, failed.Failed["acme"])

		after := h.snapshot(t)
		for key, value := range before {
			assert.Equal(t, value, after[key], "the pass changed %q", key)
		}
		assert.Empty(t, h.get(t, tombstoneKey("acme")))
	})
}

// undoGates are the two states of the undo feature; while it is not active an
// undone id is retired as a deleted one.
var undoGates = map[string]func() error{
	"undo active":     undoActive,
	"undo not active": func() error { return errors.New("test: feature not active") },
}

// pastReconcileAge is a clock at which every create so far is old enough to
// be undone.
func pastReconcileAge() time.Time {
	return time.Now().Add(ProvisioningReconcileAge + time.Minute)
}

// requireMovable asserts that the volume catalog of svc does not hold tenant
// "acme" as one that is being deleted: an admit gets as far as the nodes'
// reports, of which this catalog has none.
func requireMovable(t *testing.T, svc *TenantService) {
	t.Helper()
	ctx := context.Background()
	catalog, ok := svc.volumeAllocator.(*volume.Catalog)
	require.True(t, ok)
	_, err := catalog.CreatePool(ctx, volume.CreatePoolRequest{Name: "spare", Provider: "dir"})
	require.NoError(t, err)
	assigned, err := catalog.Resolve(ctx, "acme")
	require.NoError(t, err)
	assert.False(t, assigned.Retiring, "the assignment is marked for deletion")
	_, err = catalog.AdmitMove(ctx, volume.MoveAdmitRequest{TenantID: "acme", ToPool: "spare", ReplicaNodes: []string{"node-a"}})
	var conflict *volume.MoveConflictError
	require.ErrorAs(t, err, &conflict)
	assert.Equal(t, "node-a", conflict.NodeID, "the move is refused for the tenant: %v", err)
}

// A create that ends after the pass selected its record, and before the pass
// retired it, keeps its tenant whole.
func TestReconcileProvisioning_CreateEndsBeforeItsUndoCommits(t *testing.T) {
	for name, gate := range undoGates {
		t.Run(name, func(t *testing.T) {
			eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
				ctx := context.Background()
				setUndoGate(h.svc, gate)
				bound, release, created := make(chan struct{}), make(chan struct{}), make(chan error, 1)

				// The undo reads the tombstone last before it commits: the
				// create ends there. The fence read before it marks the undo
				// as past its own read of the record.
				var pass, selected, ended atomic.Bool
				h.hooks.read = func(key string) error {
					if pass.Load() && key == provisionFenceKey("acme") {
						selected.Store(true)
					}
					if selected.Load() && key == tombstoneKey("acme") && ended.CompareAndSwap(false, true) {
						close(release)
						assert.NoError(t, <-created)
					}
					return nil
				}
				var tried atomic.Bool
				h.hooks.before = func(writes []kvstore.KV) error {
					if writesKey(writes, tombstoneKey("acme")) {
						tried.Store(true)
					}
					return nil
				}
				go func() {
					_, err := h.svc.CreateTenant(ctx, "acme", "Acme", h.isolation,
						WithFirstAdmin(FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
							close(bound)
							<-release
							return nil
						})))
					created <- err
				}()
				<-bound

				pass.Store(true)
				undone, err := reconcileProvisioning(ctx, testLogger(), h.svc.(provisioningReconciler), pastReconcileAge())
				pass.Store(false)
				require.True(t, ended.Load(), "the create did not end during the pass")
				require.NoError(t, err)
				assert.Empty(t, undone)
				assert.True(t, tried.Load(), "the undo did not reach its batch")
				assert.Equal(t, StatusActive, h.status(t))
				assert.Empty(t, h.get(t, tombstoneKey("acme")), "the tenant of the ended create is retired")
				if svc, ok := h.svc.(*TenantService); ok && h.isolation == IsolationRaft {
					requireMovable(t, svc)
				}
			})
		})
	}
}

// The undo of a selected record needs that record: with another one stored,
// or none, it changes nothing, on a store with a guarded batch and without.
func TestUndoSelected_LeavesAnotherRecord(t *testing.T) {
	leavesIt := func(t *testing.T, svc TenantServicer, snapshot func() map[string]string, isolation IsolationType) {
		t.Helper()
		ctx := context.Background()
		r := svc.(provisioningReconciler)
		crashBeforeBind(t, svc, "acme", isolation)
		record, _, err := r.readTenantRecord(ctx, "acme")
		require.NoError(t, err)
		before := snapshot()
		assert.ErrorIs(t, r.undoSelected(ctx, "acme", append([]byte(" "), record...)), errTenantRecordChanged)
		assert.ErrorIs(t, r.undoSelected(ctx, "ghost", record), errTenantRecordChanged)
		assert.Equal(t, before, snapshot())
		require.NoError(t, r.undoSelected(ctx, "acme", record))
		_, err = svc.GetTenant(ctx, "acme")
		assert.ErrorIs(t, err, ErrTenantNotFound)
		assert.ErrorIs(t, r.undoSelected(ctx, "acme", record), errTenantRecordChanged, "a record that is gone")
	}
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		leavesIt(t, h.svc, func() map[string]string { return h.snapshot(t) }, h.isolation)
	})
	t.Run("kv without a guarded batch", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		require.Nil(t, provisionBatcherOf(store))
		svc := undoneKVService(t, store, "node-a", rosterOf("node-a"))
		leavesIt(t, svc, func() map[string]string {
			h := &fenceHarness{raw: store}
			return h.snapshot(t)
		}, IsolationPrefix)
	})
}

// A move that runs when the pass reaches its tenant refuses the undo, and
// nothing is written. One admitted between that check and the retirement
// stops the undo before it destroys anything, and the residue pass leaves the
// tenant's directory until the move ended.
func TestReconcileProvisioning_RunningMoveKeepsTheData(t *testing.T) {
	ctx := context.Background()
	h := newRaftFenceHarness(t)
	svc := h.svc.(*TenantService)
	setUndoGate(svc, undoGates["undo not active"])
	crashBeforeBind(t, svc, "acme", IsolationRaft)
	root, err := svc.registry.LocalTenantDataRoot(ctx, "acme")
	require.NoError(t, err)
	require.DirExists(t, root)
	moving := &movingAllocator{Allocator: svc.volumeAllocator, move: &volume.Move{TenantID: "acme"}}
	svc.volumeAllocator = moving

	undoFails := func() error {
		undone, err := reconcileProvisioning(ctx, testLogger(), svc, pastReconcileAge())
		assert.Empty(t, undone)
		var failed *ProvisioningReconcileError
		require.ErrorAs(t, err, &failed)
		return failed.Failed["acme"]
	}
	var conflict *volume.MoveConflictError
	before := h.snapshot(t)
	require.ErrorAs(t, undoFails(), &conflict)
	assert.Equal(t, before, h.snapshot(t), "a refused undo changed the store")

	moving.err = errTestStore
	require.ErrorIs(t, undoFails(), errTestStore)
	assert.Equal(t, before, h.snapshot(t), "an undo that could not read the move changed the store")

	moving.err, moving.move = nil, nil
	h.hooks.after = func(writes []kvstore.KV) error {
		if writesKey(writes, tombstoneKey("acme")) {
			moving.move = &volume.Move{TenantID: "acme"}
		}
		return nil
	}
	err = undoFails()
	var teardown *TeardownError
	require.ErrorAs(t, err, &teardown)
	require.ErrorAs(t, err, &conflict)
	require.NotNil(t, moving.move)
	assert.DirExists(t, root)

	_, err = svc.ReconcileDeletedTenants(ctx)
	require.ErrorAs(t, err, &conflict)
	assert.DirExists(t, root, "the residue pass removed a directory the move owns")

	moving.move = nil
	require.NoError(t, svc.DeleteTenant(ctx, "acme"))
	_, err = svc.ReconcileDeletedTenants(ctx)
	require.NoError(t, err)
	assert.NoDirExists(t, root)
}

// retireSelected treats a tombstone that is there already as putTombstone
// does, and gives up after its attempts.
func TestRetireSelected_ExistingTombstone(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	info := &TenantInfo{ID: "acme"}
	retired := newTombstone(info, now)
	recorded := newTombstone(info, now)
	recorded.Deletion = &DeletionRecord{}
	undone := newUndoneTombstone(info, now)
	encode := func(ts *Tombstone) string {
		data, err := json.Marshal(ts)
		require.NoError(t, err)
		return string(data)
	}
	for _, tc := range []struct {
		name    string
		held    string
		ts      *Tombstone
		keeps   bool
		refused bool
	}{
		{name: "undo over an undo", held: encode(newUndoneTombstone(info, now)), ts: undone},
		{name: "undo over a retirement", held: encode(retired), ts: undone, refused: true},
		{name: "undo over an undecodable one", held: "{", ts: undone, refused: true},
		{name: "retirement over an undo", held: encode(undone), ts: recorded},
		{name: "retirement over one without a record", held: encode(retired), ts: recorded},
		{name: "retirement over one with a record", held: encode(recorded), ts: retired, keeps: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := kvstoretest.NewGuardedMemoryStore()
			h := &fenceHarness{raw: store}
			h.put(t, MetadataKey("acme"), "record")
			h.put(t, tombstoneKey("acme"), tc.held)
			err := retireSelected(ctx, store, store.Get, "acme", []byte("record"), tc.ts)
			if tc.refused {
				var deleted *TenantDeletedError
				require.ErrorAs(t, err, &deleted)
				assert.Equal(t, "record", h.get(t, MetadataKey("acme")))
				assert.Equal(t, tc.held, h.get(t, tombstoneKey("acme")))
				return
			}
			require.NoError(t, err)
			assert.Empty(t, h.get(t, MetadataKey("acme")))
			want := encode(tc.ts)
			if tc.keeps {
				want = tc.held
			}
			assert.Equal(t, want, h.get(t, tombstoneKey("acme")))
		})
	}

	// A batch that never applies although nothing changed.
	store := kvstoretest.NewGuardedMemoryStore()
	require.NoError(t, store.Put(ctx, MetadataKey("acme"), []byte("record")))
	err := retireSelected(ctx, lostBatch{}, store.Get, "acme", []byte("record"), undone)
	var pending *TenantUndoPendingError
	assert.ErrorAs(t, err, &pending)
	err = retireSelected(ctx, lostBatch{}, store.Get, "acme", []byte("record"), recorded)
	assert.ErrorIs(t, err, errTombstoneContended)

	// A fence set since the undo looked for one.
	require.NoError(t, store.Put(ctx, provisionFenceKey("acme"), []byte("{}")))
	requireCleanupRefused(t, retireSelected(ctx, store, store.Get, "acme", []byte("record"), undone))
}

// lostBatch is a guarded batch whose guards never hold.
type lostBatch struct{}

func (lostBatch) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return false, nil
}

func TestCreateTenant_ReconcileLeavesYoungProvisioning(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			crashBeforeBind(t, svc, "acme", fx.isolation)
			left, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)

			r := svc.(provisioningReconciler)
			inside := left.CreatedAt.Add(ProvisioningReconcileAge - time.Minute)
			undone, err := reconcileProvisioning(ctx, testLogger(), r, inside)
			require.NoError(t, err)
			assert.Empty(t, undone)
			// The service's own pass, at the real clock, leaves it too.
			undone, err = r.ReconcileProvisioning(ctx)
			require.NoError(t, err)
			assert.Empty(t, undone)

			kept, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err, "a create inside the bound was swept")
			assert.Equal(t, StatusProvisioning, kept.Status)
		})
	}
}

func TestCreateTenant_ReconcileLeavesActiveTenants(t *testing.T) {
	for _, fx := range provisioningFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			_, err := svc.CreateTenant(ctx, "acme", "Acme", fx.isolation, testFirstAdmin())
			require.NoError(t, err)

			r := svc.(provisioningReconciler)
			undone, err := reconcileProvisioning(ctx, testLogger(), r, time.Now().Add(24*time.Hour))
			require.NoError(t, err)
			assert.Empty(t, undone)
			_, err = svc.GetTenant(ctx, "acme")
			assert.NoError(t, err)
		})
	}
}

func TestReconcileDeletedTenants_UndoesUnfinishedCreates(t *testing.T) {
	store := seal.NewMemoryBackend()
	svc := undoneService(t, store, "node-a")
	ctx := context.Background()
	crashBeforeBind(t, svc, "acme", IsolationPrefix)
	// Age the record past the bound, as a node restarted long after the
	// crash finds it.
	_, err := svc.swapRecord(ctx, "acme", func(info *TenantInfo) (func(error), error) {
		info.CreatedAt = info.CreatedAt.Add(-ProvisioningReconcileAge - time.Minute)
		return nil, nil
	})
	require.NoError(t, err)

	_, err = svc.ReconcileDeletedTenants(ctx)
	require.NoError(t, err)
	_, err = svc.GetTenant(ctx, "acme")
	assert.ErrorIs(t, err, ErrTenantNotFound, "the boot reconcile left an unfinished create")
}

func TestStatus_ProvisioningSetOrLeftByNoStatusChange(t *testing.T) {
	for _, s := range []Status{StatusActive, StatusSuspended, StatusDisabled, "", "bogus"} {
		assert.False(t, s.CanTransitionTo(StatusProvisioning), "%q -> provisioning allowed", s)
		assert.False(t, StatusProvisioning.CanTransitionTo(s), "provisioning -> %q allowed", s)
	}
	assert.False(t, StatusProvisioning.IsActive())
	assert.True(t, StatusProvisioning.Valid())
}

// TestReconcileProvisioning_FailedUndoesAreCollected: a pass undoes every
// old StatusProvisioning record, leaves young and active ones, goes on past
// an undo that fails, and reports each failed id with its undo's error in
// *ProvisioningReconcileError, beside the ids it did undo. A list failure
// ends the pass before any undo.
func TestReconcileProvisioning_FailedUndoesAreCollected(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	old := now.Add(-2 * ProvisioningReconcileAge)
	infos := []TenantInfo{
		{ID: "stuck-a", Status: StatusProvisioning, CreatedAt: old},
		{ID: "stuck-b", Status: StatusProvisioning, CreatedAt: old},
		{ID: "stuck-c", Status: StatusProvisioning, CreatedAt: old},
		{ID: "young", Status: StatusProvisioning, CreatedAt: now},
		{ID: "live", Status: StatusActive, CreatedAt: old},
	}
	errB := errors.New("undo b refused")
	errC := errors.New("undo c refused")
	var asked []string
	undo := func(id string) error {
		asked = append(asked, id)
		switch id {
		case "stuck-b":
			return errB
		case "stuck-c":
			return errC
		}
		return nil
	}

	undone, err := reconcileProvisioning(ctx, testLogger(), &fakeProvisioningRecords{infos: infos, undo: undo}, now)
	assert.Equal(t, []string{"stuck-a"}, undone)
	assert.Equal(t, []string{"stuck-a", "stuck-b", "stuck-c"}, asked, "young and active records are never undone")
	var failed *ProvisioningReconcileError
	require.ErrorAs(t, err, &failed)
	assert.Equal(t, map[string]error{"stuck-b": errB, "stuck-c": errC}, failed.Failed)
	assert.Contains(t, err.Error(), "tenant: undo unfinished creates: ")
	assert.Contains(t, err.Error(), "stuck-b: undo b refused")
	assert.Contains(t, err.Error(), "stuck-c: undo c refused")

	errList := errors.New("list failed")
	asked = nil
	undone, err = reconcileProvisioning(ctx, testLogger(), &fakeProvisioningRecords{listErr: errList, undo: undo}, now)
	assert.ErrorIs(t, err, errList)
	assert.Empty(t, undone)
	assert.Empty(t, asked)
}

// A create whose record changed or is gone when its undo runs is not
// reported as undone, and the pass logs what it knows: the record may have
// been changed by the create's end or removed by a delete.
func TestReconcileProvisioning_LogsARecordThatChangedOrIsGone(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	listed := []TenantInfo{{ID: "acme", Status: StatusProvisioning, CreatedAt: now.Add(-2 * ProvisioningReconcileAge)}}
	changed := func(string) error { return errTenantRecordChanged }
	for name, r := range map[string]provisioningRecords{
		"when the undo commits": &fakeProvisioningRecords{infos: listed, undo: changed},
		"when the undo reads it": &goneProvisioningRecords{
			fakeProvisioningRecords{infos: listed, undo: changed},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var logged bytes.Buffer
			undone, err := reconcileProvisioning(ctx, slog.New(slog.NewTextHandler(&logged, nil)), r, now)
			require.NoError(t, err)
			assert.Empty(t, undone)
			assert.Contains(t, logged.String(), "the record of an unfinished create changed or was removed before its undo")
			assert.Contains(t, logged.String(), "tenant_id=acme")
			assert.NotContains(t, logged.String(), "a create ended")
		})
	}
}

// goneProvisioningRecords lists records that are gone when they are read.
type goneProvisioningRecords struct{ fakeProvisioningRecords }

func (*goneProvisioningRecords) readTenantRecord(context.Context, string) ([]byte, *TenantInfo, error) {
	return nil, nil, ErrTenantNotFound
}

// TestCreateTenant_SystemTenantMustBePrefix: on the internal bootstrap path,
// which the reserved-id check lets through, the system tenant id is refused
// any isolation but prefix, before anything is written.
func TestCreateTenant_SystemTenantMustBePrefix(t *testing.T) {
	ctx := WithInternalCall(context.Background())
	store := seal.NewMemoryBackend()
	svc, _ := newTestServiceWithStore(t, store)
	for _, iso := range []IsolationType{IsolationBarrier, IsolationVolume, IsolationRaft} {
		_, err := svc.CreateTenant(ctx, tenantid.System, "System", iso, testFirstAdmin())
		assert.ErrorIs(t, err, ErrSystemTenantMustBePrefix, "isolation %s", iso)
		rec, gerr := store.Get(ctx, MetadataKey(tenantid.System))
		assert.True(t, gerr != nil || rec == nil, "isolation %s: a refused system create left a record", iso)
	}
}

func TestCreateTenant_ActivationRefusedUndoesTheCreate(t *testing.T) {
	store := seal.NewMemoryBackend()
	svc := undoneService(t, store, "node-a")
	ctx := context.Background()
	// A binder that succeeds after the record left provisioning (a
	// reconcile, or a hand edit of the store) must not activate it.
	binder := FirstAdminBinderFunc(func(bctx context.Context, info *TenantInfo) error {
		_, err := svc.swapRecord(bctx, info.ID, func(i *TenantInfo) (func(error), error) {
			i.Status = StatusSuspended
			return nil, nil
		})
		return err
	})
	_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(binder))
	var bindErr *FirstAdminBindError
	require.True(t, errors.As(err, &bindErr), "CreateTenant = %v, want *FirstAdminBindError", err)
	assert.NoError(t, bindErr.UndoErr)
	var act *TenantActivationError
	require.True(t, errors.As(err, &act), "cause = %v", err)
	var te *StatusTransitionError
	assert.True(t, errors.As(err, &te))
	_, err = svc.GetTenant(ctx, "acme")
	assert.ErrorIs(t, err, ErrTenantNotFound)
}
