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

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// authDisabledCeremonyUsers is the ceremony set of the embedded user client.
type authDisabledCeremonyUsers interface {
	GetUser(ctx context.Context, id uint64) (*transport.User, error)
	ActivatePending(ctx context.Context, userID uint64) (*transport.User, error)
	RecordLogin(ctx context.Context, userID uint64, at time.Time) error
}

// authDisabledCeremonyNode boots a node with auth disabled, a service
// principal holding the ceremony grants and tenant acme: standalone with a
// prefix tenant, or clustered with a raft tenant, because the refusal must
// hold in both modes.
func authDisabledCeremonyNode(t *testing.T, prefix string, raft bool) *Node {
	t.Helper()
	// The ceremony context acts only in a non-strict tenant (owner ruling
	// 1807 item 1), which a FIPS-140 build's strict floor never leaves.
	withoutFIPSFloor(t)
	ctx := context.Background()
	principal := prefix + "-standalone"
	if raft {
		principal = prefix + "-raft"
	}
	permission.RegisterRoleGrant(principal, permission.UsersRead, permission.UsersEnable, permission.UsersRecordLogin)
	if raft {
		cfg := newRaftIsolationConfig(t)
		cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
		n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil,
			WithTenantIsolation(), WithDefaultTenantEntitlements(raftEntitlements()),
			WithNoSyncWrites(), WithServicePrincipal(principal))
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })
		createDefaultPool(t, n)
		createRaftTenant(t, n, "acme", "Acme Corp")
		return n
	}
	n, err := NewStandaloneNode(ctx, newTenantIsolationConfig(t), nil,
		WithTenantIsolation(), WithServicePrincipal(principal))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	_, err = n.Services().Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)
	return n
}

// TestTenantServiceCeremony_AuthDisabledRefusesEveryOperation: with auth
// disabled the node has no authorization middleware, so nothing would check
// the target's tenant; each ceremony operation is refused fail-closed and
// writes nothing.
func TestTenantServiceCeremony_AuthDisabledRefusesEveryOperation(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			n := authDisabledCeremonyNode(t, "auth-off-ops", raft)
			acme := tenant.WithTenantID(context.Background(), "acme")
			active := createRaftCeremonyUser(t, n, "acme", "off-active", user.LifecycleActive)
			pending := createRaftCeremonyUser(t, n, "acme", "off-pending", user.LifecyclePending)

			svcCtx, err := n.TenantServiceContext(context.Background(), "acme")
			require.NoError(t, err)
			users, ok := n.Client().Users().(authDisabledCeremonyUsers)
			require.Truef(t, ok, "the embedded user client %T lacks a ceremony method", n.Client().Users())

			requireAbsent := func(op string, err error) {
				t.Helper()
				var absent *embedded.CeremonyAuthMiddlewareAbsentError
				require.Truef(t, errors.As(err, &absent) && absent.Method == op,
					"%s = %v (%T); want *CeremonyAuthMiddlewareAbsentError", op, err, err)
			}
			_, err = users.GetUser(svcCtx, active.ID)
			requireAbsent("GetUser", err)
			_, err = users.ActivatePending(svcCtx, pending.ID)
			requireAbsent("ActivatePending", err)
			requireAbsent("RecordLogin", users.RecordLogin(svcCtx, active.ID, time.Time{}))

			stillPending, err := n.Services().User.GetUser(acme, pending.ID)
			require.NoError(t, err)
			require.Equal(t, user.LifecyclePending, stillPending.Lifecycle)
			unstamped, err := n.Services().User.GetUser(acme, active.ID)
			require.NoError(t, err)
			require.Nil(t, unstamped.LastAuth)
		})
	}
}

// suspendAfterRead is the node's user service with one interleaving: the
// first GetUser of target answers the active record, then suspends the
// account before the caller's next step.
type suspendAfterRead struct {
	user.UserServicer
	target  uint64
	suspend func() error
	done    bool
}

func (s *suspendAfterRead) GetUser(ctx context.Context, id uint64) (*user.User, error) {
	u, err := s.UserServicer.GetUser(ctx, id)
	if err == nil && id == s.target && !s.done {
		s.done = true
		if serr := s.suspend(); serr != nil {
			return nil, serr
		}
	}
	return u, err
}

// TestRecordLogin_SuspendBetweenCheckAndWrite: a suspend that commits after
// RecordLogin read the account active, and before its write, refuses the
// write with *transport.AccountNotActiveError and leaves LastAuth unset.
func TestRecordLogin_SuspendBetweenCheckAndWrite(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			n := authDisabledCeremonyNode(t, "auth-off-login", raft)
			acme := tenant.WithTenantID(context.Background(), "acme")
			u := createRaftCeremonyUser(t, n, "acme", "interleaved", user.LifecycleActive)
			svc := n.Services()
			hooked := &suspendAfterRead{UserServicer: svc.User, target: u.ID, suspend: func() error {
				return svc.User.SuspendUser(acme, u.ID)
			}}
			tr, err := embedded.New(svc.KV, svc.Admin, embedded.WithUserService(hooked))
			require.NoError(t, err)
			t.Cleanup(func() { _ = tr.Close() })

			err = tr.RecordLogin(acme, u.ID, time.Time{})
			var notActive *transport.AccountNotActiveError
			require.Truef(t, errors.As(err, &notActive), "RecordLogin = %v (%T); want *AccountNotActiveError", err, err)
			require.Equal(t, string(user.LifecycleSuspended), notActive.Lifecycle)
			require.True(t, hooked.done, "the suspend did not run between the check and the write")

			stored, err := svc.User.GetUser(acme, u.ID)
			require.NoError(t, err)
			require.Equal(t, user.LifecycleSuspended, stored.Lifecycle)
			require.Nil(t, stored.LastAuth, "a refused RecordLogin stamped the suspended account")
		})
	}
}

// TestRecordLogin_DeletingBetweenCheckAndWrite: the account is active at
// RecordLogin's read and enters deleting before its LastAuth write. The
// store's terminal guard refuses the write; the caller gets
// *transport.AccountNotActiveError for "deleting" and nothing is stamped.
func TestRecordLogin_DeletingBetweenCheckAndWrite(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			n := authDisabledCeremonyNode(t, "auth-off-login-del", raft)
			acme := tenant.WithTenantID(context.Background(), "acme")
			u := createRaftCeremonyUser(t, n, "acme", "deleted-mid-login", user.LifecycleActive)
			svc := n.Services()
			hooked := &suspendAfterRead{UserServicer: svc.User, target: u.ID, suspend: func() error {
				_, err := svc.User.UpdateUser(acme, &user.UpdateUserRequest{ID: u.ID, Lifecycle: user.LifecycleDeleting})
				return err
			}}
			tr, err := embedded.New(svc.KV, svc.Admin, embedded.WithUserService(hooked))
			require.NoError(t, err)
			t.Cleanup(func() { _ = tr.Close() })

			err = tr.RecordLogin(acme, u.ID, time.Time{})
			var notActive *transport.AccountNotActiveError
			require.Truef(t, errors.As(err, &notActive), "RecordLogin = %v (%T); want *AccountNotActiveError", err, err)
			require.Equal(t, string(user.LifecycleDeleting), notActive.Lifecycle)
			require.True(t, hooked.done, "the deletion mark did not land between the check and the write")

			stored, err := svc.User.GetUser(acme, u.ID)
			require.NoError(t, err)
			require.Equal(t, user.LifecycleDeleting, stored.Lifecycle)
			require.Nil(t, stored.LastAuth, "a refused RecordLogin stamped the deleting account")
		})
	}
}
