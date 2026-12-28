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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

var errBindRefused = errors.New("first admin refused")

// callerKey marks the caller's context, so a test can see the binder runs on
// it and not on a fresh one.
type callerKey struct{}

// failingBinder fails to bind, after cancelling the caller's context: the
// undo must not depend on the caller's deadline.
func failingBinder(cancel context.CancelFunc, calls *int) FirstAdminBinder {
	return FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
		*calls++
		if cancel != nil {
			cancel()
		}
		return errBindRefused
	})
}

func requireBindError(t *testing.T, err error, id string) {
	t.Helper()
	var bindErr *FirstAdminBindError
	require.True(t, errors.As(err, &bindErr), "CreateTenant = %v, want *FirstAdminBindError", err)
	assert.Equal(t, id, bindErr.TenantID)
	assert.ErrorIs(t, err, errBindRefused)
	assert.NoError(t, bindErr.UndoErr)
}

func TestCreateTenant_BinderRunsAfterCommitInTenantContext(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.WithValue(WithTenantID(context.Background(), "caller"), callerKey{}, "the caller")

	var bound *TenantInfo
	binder := FirstAdminBinderFunc(func(bctx context.Context, info *TenantInfo) error {
		assert.Equal(t, "acme", FromContext(bctx), "binder context is not re-bound to the new tenant")
		assert.Equal(t, "the caller", bctx.Value(callerKey{}), "binder context is not the caller's")
		committed, err := svc.GetTenant(bctx, "acme")
		require.NoError(t, err, "the tenant record is not committed when the binder runs")
		assert.Equal(t, "Acme", committed.Name)
		bound = info
		return nil
	})

	info, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(binder))
	require.NoError(t, err)
	require.NotNil(t, bound, "binder never ran")
	assert.Same(t, info, bound, "binder got a record other than the one CreateTenant returns")
	assert.Equal(t, "caller", FromContext(ctx), "caller's context changed")
}

func TestCreateTenant_BindFailureUndoesTheCreate(t *testing.T) {
	for _, isolation := range []IsolationType{IsolationPrefix, IsolationBarrier} {
		t.Run(string(isolation), func(t *testing.T) {
			svc, reg := newTestService(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls int

			_, err := svc.CreateTenant(ctx, "acme", "Acme", isolation, WithFirstAdmin(failingBinder(cancel, &calls)))
			requireBindError(t, err, "acme")
			assert.Equal(t, 1, calls)

			_, err = svc.GetTenant(context.Background(), "acme")
			assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after an undone create")
			_, err = reg.GetTenant("acme")
			assert.ErrorIs(t, err, seal.ErrTenantNotFound, "registry GetTenant after an undone create")
		})
	}
}

func TestKVCreateTenant_BindFailureUndoesTheCreate(t *testing.T) {
	store := kvstore.NewMemoryKVStore()
	svc, err := NewKVTenantService(store, testLogger())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int

	_, err = svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(failingBinder(cancel, &calls)))
	requireBindError(t, err, "acme")
	assert.Equal(t, 1, calls)
	_, err = svc.GetTenant(context.Background(), "acme")
	assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after an undone create")

	// The binder runs on a successful create too, in the new tenant.
	var boundIn string
	_, err = svc.CreateTenant(context.Background(), "beta", "Beta", IsolationPrefix,
		WithFirstAdmin(FirstAdminBinderFunc(func(bctx context.Context, _ *TenantInfo) error {
			boundIn = FromContext(bctx)
			return nil
		})))
	require.NoError(t, err)
	assert.Equal(t, "beta", boundIn)
}

// TestBindFirstAdmin_CancelledCallerUndoesOnLiveContext cancels the caller's
// context inside the binder, before the undo runs, and asserts the record's
// undo still gets a live context: detached from the caller, with its own
// deadline. It fails when the undo runs on the caller's context.
func TestBindFirstAdmin_CancelledCallerUndoesOnLiveContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int
	var undoneID string
	var undoCtxErr error
	var undoHasDeadline bool

	err := bindFirstAdmin(ctx, testLogger(), failingBinder(cancel, &calls), &TenantInfo{ID: "acme"},
		func(uctx context.Context, id string) error {
			undoneID = id
			undoCtxErr = uctx.Err()
			_, undoHasDeadline = uctx.Deadline()
			return nil
		},
		func(context.Context, string) (*TenantInfo, error) {
			t.Fatal("a failed bind activated the tenant")
			return nil, nil
		})
	requireBindError(t, err, "acme")
	require.Error(t, ctx.Err(), "the caller's context is live; the test does not exercise a cancelled request")
	assert.Equal(t, 1, calls)
	assert.Equal(t, "acme", undoneID)
	assert.NoError(t, undoCtxErr, "the undo ran on the caller's cancelled context")
	assert.True(t, undoHasDeadline, "the undo context is not bounded on its own")
}

// cleaningBinder binds nothing and records, through order, when its
// activation-failure cleanup runs.
type cleaningBinder struct {
	order   *[]string
	refused error
	bindErr error
}

func (b cleaningBinder) BindFirstAdmin(context.Context, *TenantInfo) error { return b.bindErr }

func (b cleaningBinder) ActivationFailed(ctx context.Context, info *TenantInfo, cause error) error {
	*b.order = append(*b.order, "cleanup:"+info.ID+":"+FromContext(ctx))
	var act *TenantActivationError
	if !errors.As(cause, &act) {
		*b.order = append(*b.order, "cause is not the activation error")
	}
	return b.refused
}

// TestBindFirstAdmin_ActivationFailureCleansUpBeforeTheUndo fails the
// activation after a successful bind: the binder's cleanup runs before the
// undo frees the id, never after it, and a failed cleanup is reported in
// UndoErr while the undo still runs.
func TestBindFirstAdmin_ActivationFailureCleansUpBeforeTheUndo(t *testing.T) {
	activationRefused := errors.New("activation refused")
	for _, cleanupErr := range []error{nil, errors.New("drop refused")} {
		var order []string
		err := bindFirstAdmin(context.Background(), testLogger(), cleaningBinder{order: &order, refused: cleanupErr}, &TenantInfo{ID: "acme"},
			func(_ context.Context, id string) error {
				order = append(order, "undo:"+id)
				return nil
			},
			func(context.Context, string) (*TenantInfo, error) { return nil, activationRefused })
		var bindErr *FirstAdminBindError
		require.ErrorAs(t, err, &bindErr)
		require.ErrorIs(t, bindErr.Cause, activationRefused)
		assert.Equal(t, []string{"cleanup:acme:acme", "undo:acme"}, order)
		if cleanupErr == nil {
			assert.NoError(t, bindErr.UndoErr)
			continue
		}
		var ce *ActivationCleanupError
		require.ErrorAs(t, bindErr.UndoErr, &ce)
		assert.ErrorIs(t, ce, cleanupErr)
	}

	// A bind error is not an activation failure: the binder undid its own
	// writes, so no cleanup runs.
	var order []string
	bindRefused := errors.New("bind refused")
	_ = bindFirstAdmin(context.Background(), testLogger(), cleaningBinder{order: &order, bindErr: bindRefused}, &TenantInfo{ID: "acme"},
		func(_ context.Context, id string) error {
			order = append(order, "undo:"+id)
			return nil
		},
		func(context.Context, string) (*TenantInfo, error) { return nil, nil })
	assert.Equal(t, []string{"undo:acme"}, order)
}

// slowCleanupBinder is a cleaningBinder whose cleanup takes delay.
type slowCleanupBinder struct {
	cleaningBinder
	delay time.Duration
}

func (b slowCleanupBinder) ActivationFailed(ctx context.Context, info *TenantInfo, cause error) error {
	time.Sleep(b.delay)
	return b.cleaningBinder.ActivationFailed(ctx, info, cause)
}

// TestBindFirstAdmin_UndoBoundStartsAfterTheCleanup: the undo of a create
// whose activation failed gets its whole bound counted from the end of the
// binder's cleanup, not from before it, so a long cleanup cannot leave the
// undo an expired context and the tenant id occupied.
func TestBindFirstAdmin_UndoBoundStartsAfterTheCleanup(t *testing.T) {
	var order []string
	var cleanupEnd, undoDeadline time.Time
	binder := slowCleanupBinder{cleaningBinder: cleaningBinder{order: &order}, delay: 50 * time.Millisecond}
	err := bindFirstAdmin(context.Background(), testLogger(), binder, &TenantInfo{ID: "acme"},
		func(uctx context.Context, id string) error {
			cleanupEnd = time.Now()
			undoDeadline, _ = uctx.Deadline()
			order = append(order, "undo:"+id)
			return uctx.Err()
		},
		func(context.Context, string) (*TenantInfo, error) { return nil, errors.New("activation refused") })
	var bindErr *FirstAdminBindError
	require.ErrorAs(t, err, &bindErr)
	require.NoError(t, bindErr.UndoErr)
	assert.Equal(t, []string{"cleanup:acme:acme", "undo:acme"}, order)
	if undoDeadline.Before(cleanupEnd.Add(firstAdminUndoTimeout - 40*time.Millisecond)) {
		t.Fatalf("undo deadline = %v after the cleanup ended, want its whole bound %v", undoDeadline.Sub(cleanupEnd), firstAdminUndoTimeout)
	}
}

func TestCreateTenant_Raft_BindFailureUndoesTheCreate(t *testing.T) {
	svc, reg := newRaftService(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls int

	_, err := svc.CreateTenant(ctx, "rtenant", "Raft Tenant", IsolationRaft, WithFirstAdmin(failingBinder(cancel, &calls)))
	requireBindError(t, err, "rtenant")
	assert.Equal(t, 1, calls)

	_, err = svc.GetTenant(context.Background(), "rtenant")
	assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after an undone create")
	_, err = reg.GetTenant("rtenant")
	assert.ErrorIs(t, err, seal.ErrTenantNotFound, "registry GetTenant after an undone create")
}

func TestCreateTenant_BindFailureIdRetired(t *testing.T) {
	t.Run("undo gate active", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		svc := undoneService(t, store, "node-a")
		WithUndoCleanupRoster(rosterOf("node-a", "node-b"))(svc)
		ctx := context.Background()
		var calls int

		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(failingBinder(nil, &calls)))
		requireBindError(t, err, "acme")
		assert.True(t, mustReadTombstone(t, store.Get, "acme").Undone(), "the undone id carries no undone tombstone")

		// Not reused until every node acknowledges the undo.
		_, err = svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		var pending *TenantUndoPendingError
		require.True(t, errors.As(err, &pending), "re-create before every ack = %v", err)
		assert.Equal(t, []string{"node-b"}, pending.Pending)
	})
	t.Run("undo gate not active", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		svc, _ := newTestServiceWithStore(t, store)
		WithTenantUndoGate(func() error { return errUndoInactive })(svc)
		ctx := context.Background()
		var calls int

		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(failingBinder(nil, &calls)))
		requireBindError(t, err, "acme")
		var deleted *TenantDeletedError
		_, err = svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		assert.True(t, errors.As(err, &deleted), "re-create of the retired id = %v", err)
	})
	t.Run("kv", func(t *testing.T) {
		store := kvstore.NewMemoryKVStore()
		svcI, err := NewKVTenantService(store, testLogger())
		require.NoError(t, err)
		svcI.(interface{ SetTenantUndoGate(func() error) }).SetTenantUndoGate(undoActive)
		ctx := context.Background()
		var calls int

		_, err = svcI.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, WithFirstAdmin(failingBinder(nil, &calls)))
		requireBindError(t, err, "acme")
		assert.True(t, mustReadTombstone(t, store.Get, "acme").Undone(), "the undone id carries no undone tombstone")
	})
}

// testFirstAdmin is the first-admin option of a test that is not about the
// first admin: its binder binds no principal and succeeds.
func testFirstAdmin() CreateTenantOption {
	return WithFirstAdmin(FirstAdminBinderFunc(func(context.Context, *TenantInfo) error { return nil }))
}

// requireFirstAdminRequired asserts err is the *FirstAdminRequiredError for id.
func requireFirstAdminRequired(t *testing.T, err error, id string) {
	t.Helper()
	var required *FirstAdminRequiredError
	require.True(t, errors.As(err, &required), "create without a first admin = %v, want *FirstAdminRequiredError", err)
	assert.Equal(t, id, required.TenantID)
}

func TestCreateTenant_RefusesWithoutFirstAdmin(t *testing.T) {
	for _, isolation := range []IsolationType{IsolationPrefix, IsolationBarrier} {
		t.Run(string(isolation), func(t *testing.T) {
			svc, _ := newTestService(t)
			_, err := svc.CreateTenant(context.Background(), "acme", "Acme", isolation)
			requireFirstAdminRequired(t, err, "acme")
		})
	}
	t.Run("raft", func(t *testing.T) {
		svc, _ := newRaftService(t)
		_, err := svc.CreateTenant(context.Background(), "rtenant", "Raft Tenant", IsolationRaft)
		requireFirstAdminRequired(t, err, "rtenant")
	})
	t.Run("nil binder", func(t *testing.T) {
		svc, _ := newTestService(t)
		_, err := svc.CreateTenant(context.Background(), "acme", "Acme", IsolationPrefix, WithFirstAdmin(nil))
		requireFirstAdminRequired(t, err, "acme")
	})
}

func TestKVCreateTenant_RefusesWithoutFirstAdmin(t *testing.T) {
	svc, err := NewKVTenantService(kvstore.NewMemoryKVStore(), testLogger())
	require.NoError(t, err)
	_, err = svc.CreateTenant(context.Background(), "acme", "Acme", IsolationPrefix)
	requireFirstAdminRequired(t, err, "acme")
	_, err = svc.GetTenant(context.Background(), "acme")
	assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after a refused create")
	tenants, err := svc.ListTenants(context.Background())
	require.NoError(t, err)
	assert.Empty(t, tenants, "a refused create lists no tenant")

	// The id is not retired: a create that names its first admin succeeds.
	_, err = svc.CreateTenant(context.Background(), "acme", "Acme", IsolationPrefix, testFirstAdmin())
	require.NoError(t, err)
}

func TestCreateTenant_RefusalWritesNothing(t *testing.T) {
	for _, isolation := range []IsolationType{IsolationPrefix, IsolationBarrier} {
		t.Run(string(isolation), func(t *testing.T) {
			store := seal.NewMemoryBackend()
			svc, reg := newTestServiceWithStore(t, store)
			ctx := context.Background()

			_, err := svc.CreateTenant(ctx, "acme", "Acme", isolation)
			requireFirstAdminRequired(t, err, "acme")

			_, err = svc.GetTenant(ctx, "acme")
			assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after a refused create")
			_, err = reg.GetTenant("acme")
			assert.ErrorIs(t, err, seal.ErrTenantNotFound, "a refused create registers no barrier")
			tenants, err := svc.ListTenants(ctx)
			require.NoError(t, err)
			assert.Empty(t, tenants, "a refused create lists no tenant")

			// No tombstone and no retired id: the same id creates once it
			// names its first admin.
			_, err = svc.CreateTenant(ctx, "acme", "Acme", isolation, testFirstAdmin())
			require.NoError(t, err)
		})
	}
}

func TestCreateTenant_SystemTenantInternalCallExempt(t *testing.T) {
	ctx := WithInternalCall(context.Background())
	t.Run("seal", func(t *testing.T) {
		svc, _ := newTestService(t)
		info, err := svc.CreateTenant(ctx, "system", "System", IsolationPrefix)
		require.NoError(t, err)
		assert.Equal(t, "system", info.ID)
	})
	t.Run("kv", func(t *testing.T) {
		svc, err := NewKVTenantService(kvstore.NewMemoryKVStore(), testLogger())
		require.NoError(t, err)
		info, err := svc.CreateTenant(ctx, "system", "System", IsolationPrefix)
		require.NoError(t, err)
		assert.Equal(t, "system", info.ID)
	})
	t.Run("not internal", func(t *testing.T) {
		assert.False(t, FirstAdminExempt(context.Background(), "system"), "a reserved id outside an internal call is not exempt")
	})
}

func TestCreateTenant_InternalCallNonReservedIdNeedsFirstAdmin(t *testing.T) {
	ctx := WithInternalCall(context.Background())
	t.Run("seal", func(t *testing.T) {
		svc, _ := newTestService(t)
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix)
		requireFirstAdminRequired(t, err, "acme")
	})
	t.Run("kv", func(t *testing.T) {
		svc, err := NewKVTenantService(kvstore.NewMemoryKVStore(), testLogger())
		require.NoError(t, err)
		_, err = svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix)
		requireFirstAdminRequired(t, err, "acme")
	})
}
