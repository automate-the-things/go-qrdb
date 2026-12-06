// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// raftCeremonyUsers is the part of the embedded user client the ceremony
// cases call.
type raftCeremonyUsers interface {
	GetUser(ctx context.Context, id uint64) (*transport.User, error)
	GetUserByEmail(ctx context.Context, tenantID, email string) (*transport.User, error)
	GetUserByUsername(ctx context.Context, tenantID, username string) (*transport.User, error)
	ListUsers(ctx context.Context, req *transport.ListUsersRequest) (*transport.ListUsersResponse, error)
	UpdateUser(ctx context.Context, req *transport.UpdateUserRequest) (*transport.User, error)
	DeleteUser(ctx context.Context, id uint64) error
	EnableUser(ctx context.Context, id uint64) error
	ActivatePending(ctx context.Context, userID uint64) (*transport.User, error)
	ActivateWithCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*transport.User, error)
	ListRoles(ctx context.Context, req *transport.ListRolesRequest) (*transport.ListRolesResponse, error)
	AssignRole(ctx context.Context, userID uint64, roleID string) error
	RecordLogin(ctx context.Context, userID uint64, at time.Time) error
}

// raftThumbprint derives a well-formed SHA-256 certificate thumbprint from a
// seed; no certificate or key is involved.
func raftThumbprint(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// createRaftCeremonyUser creates a webauthn user in tenantID in lifecycle lc.
func createRaftCeremonyUser(t *testing.T, n *Node, tenantID, name string, lc user.Lifecycle) *user.User {
	t.Helper()
	u, err := n.Services().User.CreateUser(tenant.WithTenantID(context.Background(), tenantID), &user.CreateUserRequest{
		Username: name, Email: name + "@" + tenantID + ".test", Name: "Name " + name,
		TenantID: tenantID, Lifecycle: lc, AuthMethods: []string{"webauthn"},
	})
	require.NoErrorf(t, err, "CreateUser %s in %s", name, tenantID)
	return u
}

// requireRaftCeremonyRefused asserts err is the ceremony refusal for op.
func requireRaftCeremonyRefused(t *testing.T, op string, err error) {
	t.Helper()
	var refused *CeremonyOperationRefusedError
	if !errors.As(err, &refused) || !errors.Is(err, ErrCeremonyOperationRefused) || refused.Method != op {
		t.Errorf("%s = %v (%T); want *CeremonyOperationRefusedError for %s", op, err, err, op)
	}
}

// TestTenantServiceContext_Raft proves the tenant service context behaves on
// a clustered node with raft tenants as it does standalone: it reaches the
// ceremony set (read one user by id or email, ActivatePending, RecordLogin on
// an active user) in its own tenant only, every other operation is refused
// and audited whatever the principal holds, a tenant overridden after mint is
// refused, and a tenant suspended mid-ceremony refuses the next call.
func TestTenantServiceContext_Raft(t *testing.T) {
	// The ceremony context acts only in a non-strict tenant (owner ruling
	// 1807 item 1), which a FIPS-140 build's strict floor never leaves.
	withoutFIPSFloor(t)
	ctx := context.Background()
	principal := "tsc-raft-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	permission.RegisterRoleGrant(principal,
		permission.UsersRead, permission.UsersUpdate, permission.UsersRecordLogin, permission.UsersEnable, permission.UsersDisable,
		permission.UsersDelete, permission.UsersAddCertBinding, permission.RolesRead, permission.RolesAssign)

	cfg := newRaftIsolationConfig(t)
	trail := audit.NewRingBuffer(256)
	n, err := NewClusteredNode(ctx, cfg, raftMembers(), []server.ServerOption{server.WithAuditLogger(trail)},
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(raftEntitlements()),
		WithNoSyncWrites(),
		WithServicePrincipal(principal),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	createRaftTenant(t, n, "acme", "Acme Corp")
	createRaftTenant(t, n, "globex", "Globex")

	acme := tenant.WithTenantID(ctx, "acme")
	active := createRaftCeremonyUser(t, n, "acme", "raft-active", user.LifecycleActive)
	pending := createRaftCeremonyUser(t, n, "acme", "raft-pending", user.LifecyclePending)
	pendingCert := createRaftCeremonyUser(t, n, "acme", "raft-pending-cert", user.LifecyclePending)
	suspended := createRaftCeremonyUser(t, n, "acme", "raft-suspended", user.LifecycleActive)
	require.NoError(t, n.Services().User.SuspendUser(acme, suspended.ID))
	foreign := createRaftCeremonyUser(t, n, "globex", "raft-foreign", user.LifecyclePending)

	svcCtx, err := n.TenantServiceContext(ctx, "acme")
	require.NoError(t, err)
	users, ok := n.Client().Users().(raftCeremonyUsers)
	require.Truef(t, ok, "the embedded user client %T lacks a ceremony method", n.Client().Users())

	// Read by id and by email, in the context's own tenant only.
	byID, err := users.GetUser(svcCtx, active.ID)
	require.NoError(t, err, "users:read in the context's own tenant")
	require.Equal(t, active.Email, byID.Email)
	byEmail, err := users.GetUserByEmail(svcCtx, "acme", active.Email)
	require.NoError(t, err)
	require.Equal(t, active.ID, byEmail.ID)
	_, err = users.GetUser(svcCtx, foreign.ID)
	require.Error(t, err, "users:read of another tenant's user by id must be refused")
	_, err = users.ActivatePending(svcCtx, foreign.ID)
	require.Error(t, err, "ActivatePending of another tenant's user must be refused")

	// ActivatePending: pending to active.
	got, err := users.ActivatePending(svcCtx, pending.ID)
	require.NoError(t, err)
	require.Equal(t, string(user.LifecycleActive), got.Lifecycle)

	// ActivateWithCertBinding is outside the set (ruling 362): refused, and
	// the pending user stays pending with no binding.
	_, err = users.ActivateWithCertBinding(svcCtx, pendingCert.ID, raftThumbprint(t.Name()+"/pending"), 0)
	requireRaftCeremonyRefused(t, "ActivateWithCertBinding", err)
	stored, err := n.Services().User.GetUser(acme, pendingCert.ID)
	require.NoError(t, err)
	require.Empty(t, stored.CertBindings)
	require.Equal(t, user.LifecyclePending, stored.Lifecycle)

	// RecordLogin: an active account only, stamped at no later than now.
	require.NoError(t, users.RecordLogin(svcCtx, active.ID, time.Now().Add(24*time.Hour)))
	stamped, err := n.Services().User.GetUser(acme, active.ID)
	require.NoError(t, err)
	require.NotNil(t, stamped.LastAuth)
	require.False(t, stamped.LastAuth.After(time.Now()), "a future RecordLogin time is clamped to now")
	for name, id := range map[string]uint64{"pending": pendingCert.ID, "suspended": suspended.ID} {
		var notActive *transport.AccountNotActiveError
		err := users.RecordLogin(svcCtx, id, time.Time{})
		require.Truef(t, errors.As(err, &notActive), "RecordLogin(%s) = %v (%T); want *AccountNotActiveError", name, err, err)
		u, err := n.Services().User.GetUser(acme, id)
		require.NoError(t, err)
		require.Nilf(t, u.LastAuth, "a refused RecordLogin stamped the %s user", name)
	}

	// A context whose tenant is overridden after mint is refused.
	overridden := tenant.WithTenantID(svcCtx, "globex")
	_, err = users.GetUser(overridden, foreign.ID)
	require.ErrorIs(t, err, auth.ErrCeremonyTenantOverridden)
	_, err = users.ActivatePending(overridden, foreign.ID)
	require.ErrorIs(t, err, auth.ErrCeremonyTenantOverridden)

	// Everything else: refused, whatever the principal holds.
	for _, req := range []transport.UpdateUserRequest{
		{ID: active.ID, Email: "moved@acme.test"},
		{ID: active.ID, AuthMethods: []string{}},
		{ID: active.ID, Lifecycle: string(user.LifecycleDisabled)},
	} {
		_, err := users.UpdateUser(svcCtx, &req)
		requireRaftCeremonyRefused(t, "UpdateUser", err)
	}
	requireRaftCeremonyRefused(t, "EnableUser", users.EnableUser(svcCtx, suspended.ID))
	requireRaftCeremonyRefused(t, "DeleteUser", users.DeleteUser(svcCtx, active.ID))
	_, err = users.GetUserByUsername(svcCtx, "acme", active.Username)
	requireRaftCeremonyRefused(t, "GetUserByUsername", err)
	_, err = users.ListRoles(svcCtx, &transport.ListRolesRequest{TenantID: "acme"})
	requireRaftCeremonyRefused(t, "ListRoles", err)
	requireRaftCeremonyRefused(t, "AssignRole", users.AssignRole(svcCtx, active.ID, "admin"))
	_, err = users.ListUsers(svcCtx, &transport.ListUsersRequest{TenantID: "globex"})
	require.Error(t, err, "listing another tenant's users must be refused")

	after, err := n.Services().User.GetUser(acme, active.ID)
	require.NoError(t, err)
	require.Equal(t, active.Email, after.Email)
	require.Equal(t, user.LifecycleActive, after.Lifecycle)
	require.Len(t, after.AuthMethods, 1)
	require.Len(t, after.RoleIDs, len(active.RoleIDs))
	sus, err := n.Services().User.GetUser(acme, suspended.ID)
	require.NoError(t, err)
	require.Equal(t, user.LifecycleSuspended, sus.Lifecycle, "a refused EnableUser moved the suspended user")

	// Every refusal so far reached the trail, marked as the ceremony's.
	refusals, err := trail.Query(ctx, audit.Filter{TenantID: "acme", Action: "auth.ceremony"})
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, ev := range refusals.Events {
		require.Equal(t, auth.TenantServiceCeremonyKind, fmt.Sprint(ev.Attributes[auth.PrincipalKindMetadataKey]))
		seen[fmt.Sprint(ev.Attributes["method"])] = true
	}
	for _, method := range []string{"ActivateWithCertBinding", "UpdateUser", "EnableUser", "DeleteUser", "GetUserByUsername", "ListRoles", "AssignRole"} {
		require.Truef(t, seen[method], "no audited refusal of %s; seen %v", method, seen)
	}

	// The lifetime: a context acts until tenantServiceContextLifetime has
	// passed, then every call is refused; a fresh context acts again.
	now := time.Now()
	oldClock := ceremonyNow
	ceremonyNow = func() time.Time { return now }
	t.Cleanup(func() { ceremonyNow = oldClock })
	timed, err := n.TenantServiceContext(ctx, "acme")
	require.NoError(t, err)
	now = now.Add(tenantServiceContextLifetime - time.Second)
	_, err = users.GetUser(timed, active.ID)
	require.NoError(t, err, "GetUser within the lifetime")
	now = now.Add(time.Second)
	_, err = users.GetUser(timed, active.ID)
	require.ErrorIs(t, err, ErrTenantServiceContextExpired, "GetUser at the lifetime")
	_, err = users.ActivatePending(timed, active.ID)
	require.ErrorIs(t, err, ErrTenantServiceContextExpired, "ActivatePending at the lifetime")
	fresh, err := n.TenantServiceContext(ctx, "acme")
	require.NoError(t, err)
	_, err = users.GetUser(fresh, active.ID)
	require.NoError(t, err, "GetUser on a fresh context")

	// A tenant suspended mid-ceremony: the next call is refused.
	suspendedStatus := tenant.StatusSuspended
	_, err = n.Services().Tenant.UpdateTenant(ctx, "acme", tenant.TenantPatch{Status: &suspendedStatus})
	require.NoError(t, err)
	var refused *TenantServiceContextError
	_, err = users.GetUser(svcCtx, active.ID)
	require.Truef(t, errors.As(err, &refused) && refused.TenantID == "acme", "GetUser after suspension = %v (%T); want *TenantServiceContextError", err, err)
	_, err = users.ActivatePending(svcCtx, active.ID)
	require.Truef(t, errors.As(err, &refused), "ActivatePending after suspension = %v (%T); want *TenantServiceContextError", err, err)
}
