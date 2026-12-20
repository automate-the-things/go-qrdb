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

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// qualifiedIdentityCall is one identity-record verb that carries the
// operator's tenant qualifier (tenantID) on the wire.
type qualifiedIdentityCall struct {
	name    string
	handler func(*Server) func(context.Context, []byte) ([]byte, error)
	extra   map[string]any
}

// qualifiedIdentityCalls lists every user and role verb #1565 gave the
// operator's tenant qualifier.
func qualifiedIdentityCalls() []qualifiedIdentityCall {
	h := func(f func(*Server, context.Context, []byte) ([]byte, error)) func(*Server) func(context.Context, []byte) ([]byte, error) {
		return func(s *Server) func(context.Context, []byte) ([]byte, error) {
			return func(ctx context.Context, p []byte) ([]byte, error) { return f(s, ctx, p) }
		}
	}
	return []qualifiedIdentityCall{
		{"user.Create", h((*Server).handleCreateUser), map[string]any{"username": "alice"}},
		{"user.Get", h((*Server).handleGetUser), map[string]any{"id": 7}},
		{"user.GetByUsername", h((*Server).handleGetUserByUsername), map[string]any{"username": "alice"}},
		{"user.GetByEmail", h((*Server).handleGetUserByEmail), map[string]any{"email": "a@example.com"}},
		{"user.GetByCertThumbprint", h((*Server).handleGetUserByCertThumbprint), map[string]any{"thumbprint": "ab"}},
		{"user.AddCertBinding", h((*Server).handleAddCertBinding), map[string]any{"userID": 7, "thumbprint": "ab"}},
		{"user.RemoveCertBinding", h((*Server).handleRemoveCertBinding), map[string]any{"userID": 7, "thumbprint": "ab"}},
		{"user.Update", h((*Server).handleUpdateUser), map[string]any{"id": 7}},
		{"user.Delete", h((*Server).handleDeleteUser), map[string]any{"id": 7}},
		{"user.List", h((*Server).handleListUsers), nil},
		{"user.Enable", h((*Server).handleEnableUser), map[string]any{"id": 7}},
		{"user.Disable", h((*Server).handleDisableUser), map[string]any{"id": 7}},
		{"user.Suspend", h((*Server).handleSuspendUser), map[string]any{"id": 7}},
		{"user.Unsuspend", h((*Server).handleUnsuspendUser), map[string]any{"id": 7}},
		{"role.Create", h((*Server).handleCreateRole), map[string]any{"id": "r1", "name": "r1"}},
		{"role.Get", h((*Server).handleGetRole), map[string]any{"id": "r1"}},
		{"role.GetByName", h((*Server).handleGetRoleByName), map[string]any{"name": "r1"}},
		{"role.Update", h((*Server).handleUpdateRole), map[string]any{"id": "r1", "name": "r1"}},
		{"role.Delete", h((*Server).handleDeleteRole), map[string]any{"id": "r1"}},
		{"role.List", h((*Server).handleListRoles), nil},
		{"role.Assign", h((*Server).handleAssignRole), map[string]any{"userID": 7, "roleID": "r1"}},
		{"role.Unassign", h((*Server).handleUnassignRole), map[string]any{"userID": 7, "roleID": "r1"}},
	}
}

func (c qualifiedIdentityCall) payload(t *testing.T, tenantID string) []byte {
	t.Helper()
	body := map[string]any{"tenantID": tenantID}
	for k, v := range c.extra {
		body[k] = v
	}
	out, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// identityServicesReached returns user and role services that record any
// call that reaches them.
func identityServicesReached(t *testing.T) (*mockUserService, *mockRoleService, *bool) {
	t.Helper()
	return identityServices(t, nil)
}

// identityServices returns user and role services that record any call that
// reaches them and answer it with fail (nil: success).
func identityServices(t *testing.T, fail error) (*mockUserService, *mockRoleService, *bool) {
	t.Helper()
	reached := new(bool)
	usr := func() (*user.User, error) {
		*reached = true
		if fail != nil {
			return nil, fail
		}
		return &user.User{}, nil
	}
	rl := func() (*role.Role, error) {
		*reached = true
		if fail != nil {
			return nil, fail
		}
		return &role.Role{}, nil
	}
	op := func() error { *reached = true; return fail }
	u := &mockUserService{
		createUserFn:        func(context.Context, *user.CreateUserRequest) (*user.User, error) { return usr() },
		getUserFn:           func(context.Context, uint64) (*user.User, error) { return usr() },
		getUserByUsernameFn: func(context.Context, string, string) (*user.User, error) { return usr() },
		getUserByEmailFn:    func(context.Context, string, string) (*user.User, error) { return usr() },
		updateUserFn:        func(context.Context, *user.UpdateUserRequest) (*user.User, error) { return usr() },
		deleteUserFn:        func(context.Context, uint64) error { return op() },
		listUsersFn: func(context.Context, *user.ListUsersRequest) (*user.ListUsersResponse, error) {
			if err := op(); err != nil {
				return nil, err
			}
			return &user.ListUsersResponse{}, nil
		},
		enableUserFn:        func(context.Context, uint64) error { return op() },
		disableUserFn:       func(context.Context, uint64) error { return op() },
		suspendUserFn:       func(context.Context, uint64) error { return op() },
		unsuspendUserFn:     func(context.Context, uint64) error { return op() },
		addCertBindingFn:    func(context.Context, uint64, string, int64) (*user.User, error) { return usr() },
		removeCertBindingFn: func(context.Context, uint64, string) (*user.User, error) { return usr() },
		userByThumbprintFn:  func(context.Context, string) (*user.User, error) { return usr() },
	}
	r := &mockRoleService{
		createRoleFn:    func(context.Context, *role.CreateRoleRequest) (*role.Role, error) { return rl() },
		getRoleFn:       func(context.Context, string) (*role.Role, error) { return rl() },
		getRoleByNameFn: func(context.Context, string, string) (*role.Role, error) { return rl() },
		updateRoleFn:    func(context.Context, *role.UpdateRoleRequest) (*role.Role, error) { return rl() },
		deleteRoleFn:    func(context.Context, string) error { return op() },
		listRolesFn: func(context.Context, *role.ListRolesRequest) (*role.ListRolesResponse, error) {
			if err := op(); err != nil {
				return nil, err
			}
			return &role.ListRolesResponse{}, nil
		},
	}
	return u, r, reached
}

// errIdentityStore is the identity store's failure.
var errIdentityStore = errors.New("identity store unavailable")

// On the caller's own tenant (no qualifier) every identity verb reaches the
// store and surfaces its failure unchanged.
func TestOperatorTenantQualifier_OwnTenantSurfacesStoreError(t *testing.T) {
	for _, c := range qualifiedIdentityCalls() {
		t.Run(c.name, func(t *testing.T) {
			users, roles, reached := identityServices(t, errIdentityStore)
			srv := newTestServer(nil, nil, WithUserService(users), WithRoleService(roles))
			_, err := c.handler(srv)(context.Background(), c.payload(t, ""))
			if !errors.Is(err, errIdentityStore) || !*reached {
				t.Fatalf("err = %v (store reached %v); want the store's error", err, *reached)
			}
		})
	}
}

// A tenant qualifier that is not a tenant ID is refused as INVALID_ARGUMENT
// on every identity verb, before the user or role store is reached.
func TestOperatorTenantQualifier_MalformedTenantIDRefused(t *testing.T) {
	for _, c := range qualifiedIdentityCalls() {
		t.Run(c.name, func(t *testing.T) {
			users, roles, reached := identityServicesReached(t)
			srv := newTestServer(nil, nil, WithUserService(users), WithRoleService(roles))
			_, err := c.handler(srv)(context.Background(), c.payload(t, "globex/../acme"))
			if err == nil {
				t.Fatal("malformed tenant qualifier: want an error")
			}
			if code := ServiceErrorStatus(err); code != wire.StatusInvalidArgument {
				t.Fatalf("status = %d (%v); want INVALID_ARGUMENT", code, err)
			}
			if *reached {
				t.Fatal("the identity store was reached under a malformed tenant qualifier")
			}
		})
	}
}

// operatorQualifierServer is a server with a real auth chain: built-in roles
// in the system tenant, acme and globex.
func operatorQualifierServer(t *testing.T) (*Server, *bool) {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme", "globex")
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))
	users, roleSvc, reached := identityServicesReached(t)
	return newTestServer(nil, nil, WithUserService(users), WithRoleService(roleSvc), WithAuthMiddleware(mw)), reached
}

// A tenant's own admin naming another tenant's identity records is not the
// platform operator: every verb refuses it as PERMISSION_DENIED and never
// reaches the store.
func TestOperatorTenantQualifier_TenantAdminNamingAnotherTenantRefused(t *testing.T) {
	for _, c := range qualifiedIdentityCalls() {
		t.Run(c.name, func(t *testing.T) {
			srv, reached := operatorQualifierServer(t)
			ctx := auth.WithIdentity(context.Background(), authtest.AdminIdentity("acme", "acme-admin"))
			_, err := c.handler(srv)(ctx, c.payload(t, "globex"))
			if err == nil {
				t.Fatal("acme admin on globex records: want a refusal")
			}
			if code := ServiceErrorStatus(err); code != wire.StatusPermissionDenied {
				t.Fatalf("status = %d (%v); want PERMISSION_DENIED", code, err)
			}
			if *reached {
				t.Fatal("the identity store was reached for another tenant's records")
			}
		})
	}
}

// With an auth chain, an unauthenticated request naming a tenant is refused
// as UNAUTHENTICATED: there is no operator to admit.
func TestOperatorTenantContext_Unauthenticated(t *testing.T) {
	srv, _ := operatorQualifierServer(t)
	_, err := srv.operatorTenantContext(context.Background(), "globex", permission.UsersReadTenant)
	if !errors.Is(err, auth.ErrUnauthenticated) {
		t.Fatalf("err = %v; want auth.ErrUnauthenticated", err)
	}
}

// Without an auth chain the qualifier passes through: the identity service's
// own tenant check decides. An empty qualifier is the caller's own tenant.
func TestOperatorTenantContext_NoAuthChainAndOwnTenant(t *testing.T) {
	srv := newTestServer(nil, nil)
	ctx := context.Background()
	got, err := srv.operatorTenantContext(ctx, "globex", permission.UsersReadTenant)
	if err != nil || got != ctx {
		t.Fatalf("no auth chain: ctx changed=%v err=%v; want unchanged, nil", got != ctx, err)
	}
	got, err = srv.operatorTenantContext(ctx, "", permission.UsersReadTenant)
	if err != nil || got != ctx {
		t.Fatalf("own tenant: ctx changed=%v err=%v; want unchanged, nil", got != ctx, err)
	}
}

// errEmailStore is the user store's failure to find an e-mail address.
var errEmailStore = errors.New("user store: no user has that e-mail")

// user.GetByEmail serves a user in the caller's tenant, and surfaces the
// store's error.
func TestHandleGetUserByEmail(t *testing.T) {
	var gotTenant, gotEmail string
	users := &mockUserService{getUserByEmailFn: func(_ context.Context, tenantID, email string) (*user.User, error) {
		gotTenant, gotEmail = tenantID, email
		if email == "missing@example.com" {
			return nil, errEmailStore
		}
		return &user.User{ID: 7, Username: "alice", Email: email}, nil
	}}
	srv := newTestServer(nil, nil, WithUserService(users))
	out, err := srv.handleGetUserByEmail(context.Background(), []byte(`{"email":"alice@example.com"}`))
	if err != nil {
		t.Fatalf("get by email: %v", err)
	}
	var resp userWireResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 7 || resp.Email != "alice@example.com" || gotTenant != "" || gotEmail != "alice@example.com" {
		t.Fatalf("resp = %+v, store saw tenant %q email %q", resp, gotTenant, gotEmail)
	}
	if _, err := srv.handleGetUserByEmail(context.Background(), []byte(`{"email":"missing@example.com"}`)); !errors.Is(err, errEmailStore) {
		t.Fatalf("missing user: err = %v; want errEmailStore", err)
	}
	if _, err := srv.handleGetUserByEmail(context.Background(), []byte(`{`)); err == nil {
		t.Fatal("malformed payload: want an error")
	}
	bare := newTestServer(nil, nil)
	if _, err := bare.handleGetUserByEmail(context.Background(), []byte(`{}`)); err == nil {
		t.Fatal("no user service: want an error")
	}
}

// activatingUserService is a user store that supports the PENDING account
// activations (user.PendingActivator, user.CertActivator).
type activatingUserService struct {
	*mockUserService
	err error
}

func (a *activatingUserService) ActivatePending(_ context.Context, id uint64) (*user.User, error) {
	if a.err != nil {
		return nil, a.err
	}
	return &user.User{ID: id, Username: "pending"}, nil
}

func (a *activatingUserService) ActivateWithCertBinding(_ context.Context, id uint64, _ string, _ int64) (*user.User, error) {
	if a.err != nil {
		return nil, a.err
	}
	return &user.User{ID: id, Username: "bound"}, nil
}

// user.ActivatePending and user.ActivateWithCertBinding activate through a
// store that supports it, refuse one that does not, and surface the store's
// refusal of an account that is not pending.
func TestHandleActivatePendingAndCertBinding(t *testing.T) {
	ctx := context.Background()
	calls := []struct {
		name    string
		handler func(*Server, context.Context, []byte) ([]byte, error)
		payload string
	}{
		{"ActivatePending", (*Server).handleActivatePending, `{"user_id":9}`},
		{"ActivateWithCertBinding", (*Server).handleActivateWithCertBinding, `{"userID":9,"thumbprint":"ab"}`},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) {
			srv := newTestServer(nil, nil, WithUserService(&activatingUserService{mockUserService: &mockUserService{}}))
			out, err := c.handler(srv, ctx, []byte(c.payload))
			if err != nil {
				t.Fatalf("activate: %v", err)
			}
			var resp userWireResponse
			if err := json.Unmarshal(out, &resp); err != nil || resp.ID != 9 {
				t.Fatalf("resp = %+v err=%v; want user 9", resp, err)
			}

			notPending := &user.AccountNotPendingError{}
			refusing := newTestServer(nil, nil, WithUserService(&activatingUserService{mockUserService: &mockUserService{}, err: notPending}))
			if _, err := c.handler(refusing, ctx, []byte(c.payload)); !errors.As(err, &notPending) {
				t.Fatalf("not pending: err = %v; want *user.AccountNotPendingError", err)
			}

			unsupported := newTestServer(nil, nil, WithUserService(&mockUserService{}))
			if _, err := c.handler(unsupported, ctx, []byte(c.payload)); !errors.Is(err, user.ErrActivationUnsupported) {
				t.Fatalf("unsupported store: err = %v; want user.ErrActivationUnsupported", err)
			}
			if _, err := c.handler(srv, ctx, []byte(`{`)); err == nil {
				t.Fatal("malformed payload: want an error")
			}
			if _, err := c.handler(newTestServer(nil, nil), ctx, []byte(c.payload)); err == nil {
				t.Fatal("no user service: want an error")
			}
		})
	}
}

// Moving a strict tenant back to inherit is refused; the refusal reads the
// tenant first, so a tenant that does not exist is NotFound.
func TestRefuseIsolationPolicyLoosening(t *testing.T) {
	srv := descriptiveQUICServer(t)
	if err := refuseIsolationPolicyLoosening(context.Background(), srv.tenantSvc, "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("missing tenant: err = %v; want tenant.ErrTenantNotFound", err)
	}
	if err := refuseIsolationPolicyLoosening(context.Background(), srv.tenantSvc, "acme"); err != nil {
		t.Fatalf("inherit tenant: err = %v; want nil", err)
	}
}
