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
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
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
	ReconcileProvisioning(ctx context.Context) ([]string, error)
	ListTenants(ctx context.Context) ([]TenantInfo, error)
	UndoCreateTenant(ctx context.Context, tenantID string) error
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
			undone, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, later)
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
// reconcileFenced runs one pass and requires that it undid nothing and that,
// when it reported "acme", it reported the refusal.
func (h *fenceHarness) reconcileFenced(t *testing.T) error {
	t.Helper()
	undone, err := h.svc.(provisioningReconciler).ReconcileProvisioning(context.Background())
	assert.Empty(t, undone)
	if err == nil {
		return nil
	}
	var failed *ProvisioningReconcileError
	require.ErrorAs(t, err, &failed)
	require.Len(t, failed.Failed, 1)
	requireCleanupRefused(t, failed.Failed["acme"])
	return failed.Failed["acme"]
}

// A create that still beats keeps its fence however long it takes, and one
// whose beat is late keeps it within ProvisioningReconcileAge.
func TestReconcileProvisioning_LiveImportIsLeft(t *testing.T) {
	eachBeatHarness(t, func(t *testing.T, h *fenceHarness) {
		synctest.Test(t, func(t *testing.T) {
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				fence := h.get(t, provisionFenceKey("acme"))
				pass := func(minutes int) {
					for range minutes {
						time.Sleep(time.Minute)
						synctest.Wait()
						_ = h.reconcileFenced(t)
						require.Equal(t, fence, h.get(t, provisionFenceKey("acme")), "a live create lost its fence")
					}
				}
				pass(60)

				noBeat := func([]kvstore.KV) error { return errTestStore }
				h.hooks.setBefore(noBeat)
				pass(9)
				h.hooks.setBefore(nil)
				pass(3)

				// Nobody can beat in a store that does not answer, so what was
				// seen before the outage does not count after it.
				for _, unread := range []string{provisionFenceKey("acme"), provisionBeatKey("acme"), MetadataKey("acme")} {
					h.hooks.setBefore(noBeat)
					pass(9)
					h.hooks.read = func(key string) error {
						if key == unread {
							return errTestStore
						}
						return nil
					}
					_, err := h.svc.(provisioningReconciler).ReconcileProvisioning(context.Background())
					if unread != MetadataKey("acme") {
						require.ErrorIs(t, h.failure(t, err), errTestStore)
					}
					h.hooks.read = nil
					pass(1)
					h.hooks.setBefore(nil)
					pass(3)
				}
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, StatusActive, h.status(t))
			require.NoError(t, h.reconcileFenced(t))
			assert.Empty(t, h.get(t, provisionFenceKey("acme")))
		})
	})
}

// failure is what a pass reported for "acme".
func (h *fenceHarness) failure(t *testing.T, err error) error {
	t.Helper()
	var failed *ProvisioningReconcileError
	require.ErrorAs(t, err, &failed)
	return failed.Failed["acme"]
}

// A create that stands still for ProvisioningReconcileAge loses its fence.
// When it wakes up it neither beats nor activates.
func TestReconcileProvisioning_SupersededImportWritesNothing(t *testing.T) {
	eachBeatHarness(t, func(t *testing.T, h *fenceHarness) {
		synctest.Test(t, func(t *testing.T) {
			var after map[string]string
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				fence := h.get(t, provisionFenceKey("acme"))
				h.hooks.setBefore(func(writes []kvstore.KV) error {
					if writesKey(writes, provisionBeatKey("acme")) {
						return errTestStore
					}
					return nil
				})
				before := h.snapshot(t)
				time.Sleep(ProvisioningReconcileAge + time.Second)
				_ = h.reconcileFenced(t) // the first pass that sees it
				time.Sleep(ProvisioningReconcileAge - time.Second)
				_ = h.reconcileFenced(t)
				require.Equal(t, before, h.snapshot(t), "taken over too early")

				// A takeover the store does not answer is tried again.
				time.Sleep(time.Second)
				h.hooks.setBefore(func([]kvstore.KV) error { return errTestStore })
				require.ErrorIs(t, h.reconcileFenced(t), errTestStore)
				require.Equal(t, before, h.snapshot(t))
				h.hooks.setBefore(nil)
				_ = h.reconcileFenced(t)
				claim := h.get(t, provisionFenceKey("acme"))
				h.requireClaim(t, claim, fence)
				before[provisionFenceKey("acme")] = claim
				after = h.snapshot(t)
				require.Equal(t, before, after, "the takeover changed more than the fence")

				// Later passes leave the claim.
				for range 30 {
					time.Sleep(ProvisionBeatInterval)
					synctest.Wait()
					_ = h.reconcileFenced(t)
				}
				require.Equal(t, after, h.snapshot(t), "a superseded create wrote a beat")
				return nil
			})
			requireProvisionSuperseded(t, err)
			requireCleanupRefused(t, err)
			assert.Equal(t, after, h.snapshot(t), "a superseded create wrote")
			assert.Equal(t, StatusProvisioning, h.status(t))
		})
	})
}

func TestReconcileProvisioning_RefusesFencedTenantAndReportsIt(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		ctx := context.Background()
		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		before := h.snapshot(t)
		crashBeforeBind(t, h.svc, "plain", h.isolation)

		r := h.svc.(provisioningReconciler)
		later := time.Now().Add(ProvisioningReconcileAge + time.Minute)
		undone, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, later)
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
			undone, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, inside)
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
			undone, err := reconcileProvisioning(ctx, testLogger(), r.ListTenants, r.UndoCreateTenant, time.Now().Add(24*time.Hour))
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
	list := func(context.Context) ([]TenantInfo, error) { return infos, nil }
	errB := errors.New("undo b refused")
	errC := errors.New("undo c refused")
	var asked []string
	undo := func(_ context.Context, id string) error {
		asked = append(asked, id)
		switch id {
		case "stuck-b":
			return errB
		case "stuck-c":
			return errC
		}
		return nil
	}

	undone, err := reconcileProvisioning(ctx, testLogger(), list, undo, now)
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
	undone, err = reconcileProvisioning(ctx, testLogger(),
		func(context.Context) ([]TenantInfo, error) { return nil, errList }, undo, now)
	assert.ErrorIs(t, err, errList)
	assert.Empty(t, undone)
	assert.Empty(t, asked)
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
