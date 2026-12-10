package tenant

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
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
		{name: "standalone", isolation: IsolationBarrier, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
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
		{name: "kv", isolation: IsolationVolume /* seal-less: Q2 */, new: func(t *testing.T) (TenantServicer, tombstoneReader) {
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
// dies there. It returns what the binder saw stored for the tenant.
func crashBeforeBind(t *testing.T, svc TenantServicer, id string, isolation IsolationType) (seen *TenantInfo) {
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
		_, _ = svc.CreateTenant(context.Background(), id, "Crashed "+id, isolation, WithFirstAdmin(binder))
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
	crashBeforeBind(t, svc, "acme", IsolationBarrier)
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
	_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationBarrier, WithFirstAdmin(binder))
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
