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

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// bindingServer serves the full HTTP chain over the binding fixture as caller.
func bindingServer(t *testing.T, caller *auth.Identity, opts ...authmw.Option) (*Server, *authtest.BindingUsers) {
	t.Helper()
	users := authtest.NewBindingUsers()
	roles := authtest.BindingRoles(t)
	opts = append([]authmw.Option{authmw.WithRoleResolver(roles),
		authmw.WithAuthenticator(authtest.NewFixedAuthenticator(caller)),
		authmw.WithUserService(users)}, opts...)
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithUserService(users),
		WithRoleService(roles),
		WithAuthMiddleware(authmw.New(rbac.New(roles), opts...)),
	)
	return srv, users
}

func serve(srv *Server, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, req)
	return rec
}

// TestTenantAdmin_BodyNamedTenantOrUser drives, as acme's administrator, the
// routes whose body names a tenant or a user, with bodies whose keys differ
// only in case or repeat (encoding/json matches a struct field
// case-insensitively and the last occurrence wins). Whatever the handler
// decodes is what is acted on, and it acts in acme only: another tenant named
// is refused, another tenant's user is not found, and neither writes.
func TestTenantAdmin_BodyNamedTenantOrUser(t *testing.T) {
	globexAdmin := role.SystemRoleID(authtest.OtherTenant, role.RoleNameAdmin)
	tests := []struct {
		name    string
		path    string
		body    string
		status  int
		created []string
	}{
		{
			name:   "case-variant tenant on create",
			path:   "/users",
			body:   `{"username":"mallory","without_email_login_key":true,"tenant_id":"acme","TENANT_ID":"globex"}`,
			status: http.StatusForbidden,
		},
		{
			name:    "duplicate tenant key on create: the last one is the one authorized",
			path:    "/users",
			body:    `{"username":"carol","without_email_login_key":true,"tenant_id":"globex","tenant_id":"acme"}`,
			status:  http.StatusCreated,
			created: []string{authtest.BindingTenant},
		},
		{
			name:   "case-variant user on assign",
			path:   "/roles/assign",
			body:   `{"user_id":"200","USER_ID":"300","role_id":"` + globexAdmin + `"}`,
			status: http.StatusNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, users := bindingServer(t, authtest.BindingTenantAdmin())
			rec := serve(srv, http.MethodPost, tt.path, tt.body)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			if got := users.Created(); !slices.Equal(got, tt.created) {
				t.Fatalf("users created in %v, want %v", got, tt.created)
			}
			if other := users.User(authtest.UserInOtherTenant); len(other.RoleIDs) != 0 {
				t.Fatalf("globex user's roles = %v, want none", other.RoleIDs)
			}
		})
	}
}

// TestIAMBody_UnreadableBodyIsRefused asserts a user or role administration
// route refuses a body it cannot read: an undecodable body is 400, one past
// maxIAMRequestBytes 413, and neither reaches the store.
func TestIAMBody_UnreadableBodyIsRefused(t *testing.T) {
	tests := []struct {
		name   string
		body   string
		status int
	}{
		{name: "undecodable", body: `{"tenant_id":"acme",`, status: http.StatusBadRequest},
		{name: "oversize", body: `{"username":"x","tenant_id":"acme","pad":"` + strings.Repeat("x", 2<<20) + `"}`, status: http.StatusRequestEntityTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, users := bindingServer(t, authtest.BindingTenantAdmin())
			rec := serve(srv, http.MethodPost, "/users", tt.body)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			if got := users.Created(); len(got) != 0 {
				t.Fatalf("users created in %v, want none", got)
			}
		})
	}
}

// TestTenantAdmin_QueryNamedTenant asserts acme's administrator lists acme's
// users and is refused globex's.
func TestTenantAdmin_QueryNamedTenant(t *testing.T) {
	tests := []struct {
		tenant string
		status int
	}{
		{authtest.BindingTenant, http.StatusOK},
		{authtest.OtherTenant, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.tenant, func(t *testing.T) {
			srv, _ := bindingServer(t, authtest.BindingTenantAdmin())
			rec := serve(srv, http.MethodGet, "/users/list?tenantID="+tt.tenant, "")
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
		})
	}
}

// TestAssignRole_GoesThroughTheRoleAssignmentGate asserts /roles/assign
// validates the role as every other role-assignment write does: a role from
// another tenant is refused (400) and never reaches the store, while the
// target tenant's own role is assigned.
func TestAssignRole_GoesThroughTheRoleAssignmentGate(t *testing.T) {
	tests := []struct {
		name   string
		roleID string
		status int
	}{
		{name: "the user's own tenant's role", roleID: role.SystemRoleID(authtest.BindingTenant, role.RoleNameUser), status: http.StatusOK},
		{name: "another tenant's role", roleID: role.SystemRoleID(authtest.OtherTenant, role.RoleNameAdmin), status: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, users := bindingServer(t, authtest.BindingTenantAdmin())
			rec := serve(srv, http.MethodPost, "/roles/assign", `{"user_id":"200","role_id":"`+tt.roleID+`"}`)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			assigned := slices.Contains(users.User(authtest.UserInBindingTenant).RoleIDs, tt.roleID)
			if assigned != (tt.status == http.StatusOK) {
				t.Fatalf("assigned = %v, want %v", assigned, tt.status == http.StatusOK)
			}
		})
	}
}

// TestUpdateUser_DeadRoleBindingIsRefused writes RoleBindings through the
// REST update route with no RBAC configured, so the only refusal left is the
// own-tenant rule itself: a binding outside the user's own tenant is refused
// as a bad field, for a system-tenant user exactly as for a tenant user.
func TestUpdateUser_DeadRoleBindingIsRefused(t *testing.T) {
	globexAdmin := role.SystemRoleID(authtest.OtherTenant, role.RoleNameAdmin)
	acmeUser := role.SystemRoleID(authtest.BindingTenant, role.RoleNameUser)
	tests := []struct {
		name    string
		userID  uint64
		binding string
		status  int
	}{
		{name: "another tenant on a tenant user", userID: authtest.UserInBindingTenant, binding: `{"role_id":"` + globexAdmin + `","tenant_id":"` + authtest.OtherTenant + `"}`, status: http.StatusBadRequest},
		{name: "own tenant on a tenant user", userID: authtest.UserInBindingTenant, binding: `{"role_id":"` + acmeUser + `","tenant_id":"` + authtest.BindingTenant + `"}`, status: http.StatusOK},
		{name: "another tenant on a system user", userID: authtest.SystemUserID, binding: `{"role_id":"` + globexAdmin + `","tenant_id":"` + authtest.OtherTenant + `"}`, status: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			users := authtest.NewBindingUsers()
			roles := authtest.BindingRoles(t)
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
				WithUserService(users), WithRoleService(roles))
			before := len(users.User(tt.userID).RoleBindings)
			rec := serve(srv, http.MethodPut, "/users/"+strconv.FormatUint(tt.userID, 10), `{"role_bindings":[`+tt.binding+`]}`)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			if tt.status != http.StatusOK && len(users.User(tt.userID).RoleBindings) != before {
				t.Fatalf("refused binding was stored: %+v", users.User(tt.userID).RoleBindings)
			}
		})
	}
}

// TestSORole_OnlyTheTenantSOGrantsOrRevokesIt pins separation of duties over
// the tenant's Security Officer role on every REST write that can move it:
// assign, unassign, user create, and user update by role_ids (a replacement,
// so dropping the role revokes it) or role_bindings. The tenant Admin holds
// roles:assign and roles:unassign, and is refused with 403 and nothing written;
// the tenant SO is admitted. A write that leaves alice's SO membership as it
// was is not a grant or a revocation and stays an Admin's.
func TestSORole_OnlyTheTenantSOGrantsOrRevokesIt(t *testing.T) {
	so := role.SystemRoleID(authtest.BindingTenant, role.RoleNameSO)
	userRole := role.SystemRoleID(authtest.BindingTenant, role.RoleNameUser)
	alice := strconv.FormatUint(authtest.UserInBindingTenant, 10)
	tests := []struct {
		name       string
		callerIsSO bool
		aliceIsSO  bool
		method     string
		path       string
		body       string
		status     int
		wantSO     bool
	}{
		{name: "admin assigns SO", method: http.MethodPost, path: "/roles/assign", body: `{"user_id":"` + alice + `","role_id":"` + so + `"}`, status: http.StatusForbidden},
		{name: "SO assigns SO", callerIsSO: true, method: http.MethodPost, path: "/roles/assign", body: `{"user_id":"` + alice + `","role_id":"` + so + `"}`, status: http.StatusOK, wantSO: true},
		{name: "admin assigns another role to an SO", aliceIsSO: true, method: http.MethodPost, path: "/roles/assign", body: `{"user_id":"` + alice + `","role_id":"` + userRole + `"}`, status: http.StatusOK, wantSO: true},
		{name: "admin unassigns SO", aliceIsSO: true, method: http.MethodPost, path: "/roles/unassign", body: `{"user_id":"` + alice + `","role_id":"` + so + `"}`, status: http.StatusForbidden, wantSO: true},
		{name: "SO unassigns SO", callerIsSO: true, aliceIsSO: true, method: http.MethodPost, path: "/roles/unassign", body: `{"user_id":"` + alice + `","role_id":"` + so + `"}`, status: http.StatusOK},
		{name: "admin grants SO by role_ids", method: http.MethodPut, path: "/users/" + alice, body: `{"role_ids":["` + so + `"]}`, status: http.StatusForbidden},
		{name: "SO grants SO by role_ids", callerIsSO: true, method: http.MethodPut, path: "/users/" + alice, body: `{"role_ids":["` + so + `"]}`, status: http.StatusOK, wantSO: true},
		{name: "admin revokes SO by replacing role_ids", aliceIsSO: true, method: http.MethodPut, path: "/users/" + alice, body: `{"role_ids":["` + userRole + `"]}`, status: http.StatusForbidden, wantSO: true},
		{name: "SO revokes SO by replacing role_ids", callerIsSO: true, aliceIsSO: true, method: http.MethodPut, path: "/users/" + alice, body: `{"role_ids":[]}`, status: http.StatusOK},
		{name: "admin keeps SO while editing role_ids", aliceIsSO: true, method: http.MethodPut, path: "/users/" + alice, body: `{"role_ids":["` + so + `","` + userRole + `"]}`, status: http.StatusOK, wantSO: true},
		{name: "admin grants SO by role_bindings", method: http.MethodPut, path: "/users/" + alice, body: `{"role_bindings":[{"role_id":"` + so + `","tenant_id":"` + authtest.BindingTenant + `"}]}`, status: http.StatusForbidden},
		{name: "SO grants SO by role_bindings", callerIsSO: true, method: http.MethodPut, path: "/users/" + alice, body: `{"role_bindings":[{"role_id":"` + so + `","tenant_id":"` + authtest.BindingTenant + `"}]}`, status: http.StatusOK, wantSO: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, users := soRoleServer(t, tt.callerIsSO, tt.aliceIsSO, authmw.WithStrictSeparation(true))
			writes := len(users.Updated())
			rec := serve(srv, tt.method, tt.path, tt.body)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			if tt.status != http.StatusOK && len(users.Updated()) != writes {
				t.Fatalf("refused write was stored: updates %v", users.Updated()[writes:])
			}
			if got := holdsSO(users.User(authtest.UserInBindingTenant), so); got != tt.wantSO {
				t.Fatalf("alice holds SO = %v, want %v", got, tt.wantSO)
			}
		})
	}
}

// TestSORole_OnlyTheTenantSOCreatesAnSO is the create half of
// TestSORole_OnlyTheTenantSOGrantsOrRevokesIt: role_ids on a new user are a
// grant like any other.
func TestSORole_OnlyTheTenantSOCreatesAnSO(t *testing.T) {
	body := `{"username":"sam","without_email_login_key":true,"tenant_id":"` + authtest.BindingTenant +
		`","role_ids":["` + role.SystemRoleID(authtest.BindingTenant, role.RoleNameSO) + `"]}`
	tests := []struct {
		name       string
		callerIsSO bool
		status     int
		created    []string
	}{
		{name: "admin", status: http.StatusForbidden},
		{name: "SO", callerIsSO: true, status: http.StatusCreated, created: []string{authtest.BindingTenant}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, users := soRoleServer(t, tt.callerIsSO, false, authmw.WithStrictSeparation(true))
			rec := serve(srv, http.MethodPost, "/users", body)
			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tt.status, rec.Body.String())
			}
			if got := users.Created(); !slices.Equal(got, tt.created) {
				t.Fatalf("users created in %v, want %v", got, tt.created)
			}
		})
	}
}

// Outside strict separation of duties the tenant Admin grants, revokes and
// creates the so role like any other role.
func TestSORole_StandardPostureTheAdminGrantsIt(t *testing.T) {
	so := role.SystemRoleID(authtest.BindingTenant, role.RoleNameSO)
	alice := strconv.FormatUint(authtest.UserInBindingTenant, 10)
	srv, users := soRoleServer(t, false, false)
	if rec := serve(srv, http.MethodPost, "/roles/assign", `{"user_id":"`+alice+`","role_id":"`+so+`"}`); rec.Code != http.StatusOK {
		t.Fatalf("assign status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if !holdsSO(users.User(authtest.UserInBindingTenant), so) {
		t.Fatal("alice holds SO = false after the admin's assign, want true")
	}
	if rec := serve(srv, http.MethodPost, "/roles/unassign", `{"user_id":"`+alice+`","role_id":"`+so+`"}`); rec.Code != http.StatusOK {
		t.Fatalf("unassign status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if holdsSO(users.User(authtest.UserInBindingTenant), so) {
		t.Fatal("alice holds SO = true after the admin's unassign, want false")
	}
	body := `{"username":"sam","without_email_login_key":true,"tenant_id":"` + authtest.BindingTenant + `","role_ids":["` + so + `"]}`
	if rec := serve(srv, http.MethodPost, "/users", body); rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want 201: %s", rec.Code, rec.Body.String())
	}
}

// soRoleServer is bindingServer as the acme admin, holding acme's SO role
// beside Admin when callerIsSO, with alice holding it when aliceIsSO.
func soRoleServer(t *testing.T, callerIsSO, aliceIsSO bool, opts ...authmw.Option) (*Server, *authtest.BindingUsers) {
	t.Helper()
	srv, users := bindingServer(t, authtest.BindingTenantAdmin(), opts...)
	so := role.SystemRoleID(authtest.BindingTenant, role.RoleNameSO)
	seed := func(id uint64, roleIDs ...string) {
		ctx := tenant.WithTenantID(context.Background(), tenantid.System)
		if _, err := users.UpdateUser(ctx, &user.UpdateUserRequest{ID: id, RoleIDs: roleIDs}); err != nil {
			t.Fatalf("seed user %d: %v", id, err)
		}
	}
	if callerIsSO {
		// Under strict separation the SO is a separate principal: it
		// holds the so role and not the admin role.
		seed(authtest.BindingTenantAdminID, so)
	}
	if aliceIsSO {
		seed(authtest.UserInBindingTenant, so)
	}
	return srv, users
}

// holdsSO reports whether u holds the SO role so, directly or by binding.
func holdsSO(u *user.User, so string) bool {
	if slices.Contains(u.RoleIDs, so) {
		return true
	}
	for _, b := range u.RoleBindings {
		if b.RoleID == so {
			return true
		}
	}
	return false
}

// Under strict separation, role create and built-in reconcile are
// SO-exclusive acts: the tenant admin is refused, and so is an SO that also
// holds the admin role; only a separate SO passes (go-qrdb#1128).
func TestSOExclusive_RoleCreateAndReconcile(t *testing.T) {
	admin := role.SystemRoleID(authtest.BindingTenant, role.RoleNameAdmin)
	so := role.SystemRoleID(authtest.BindingTenant, role.RoleNameSO)
	ops := []struct {
		name, path, body string
		ok               int
	}{
		{name: "create role", path: "/roles", ok: http.StatusCreated,
			body: `{"name":"reviewer","tenant_id":"` + authtest.BindingTenant + `","permissions":["kv:get"]}`},
		{name: "reconcile built-in roles", path: "/roles/reconcile", ok: http.StatusOK,
			body: `{"tenant_id":"` + authtest.BindingTenant + `"}`},
	}
	callers := []struct {
		name    string
		roleIDs []string
		refused bool
	}{
		{name: "tenant admin", roleIDs: []string{admin}, refused: true},
		{name: "SO holding admin", roleIDs: []string{admin, so}, refused: true},
		{name: "separate SO", roleIDs: []string{so}},
	}
	for _, op := range ops {
		for _, c := range callers {
			t.Run(op.name+"/"+c.name, func(t *testing.T) {
				srv, users := bindingServer(t, authtest.BindingTenantAdmin(), authmw.WithStrictSeparation(true))
				ctx := tenant.WithTenantID(context.Background(), tenantid.System)
				if _, err := users.UpdateUser(ctx, &user.UpdateUserRequest{ID: authtest.BindingTenantAdminID, RoleIDs: c.roleIDs}); err != nil {
					t.Fatalf("seed caller: %v", err)
				}
				rec := serve(srv, http.MethodPost, op.path, op.body)
				want := op.ok
				if c.refused {
					want = http.StatusForbidden
				}
				if rec.Code != want {
					t.Fatalf("status = %d, want %d: %s", rec.Code, want, rec.Body.String())
				}
			})
		}
	}
}

// TestStrictTenantWithoutSO_RefusesSOExclusiveOps covers SPEC row 124: a
// tenant may be created, or a node first booted, under strict separation
// with no SO, and then only the operations that need an SO are refused.
// The tenant's sole principal is its admin, no SO is enrolled, and the
// SO-exclusive role create and built-in reconcile answer 403.
func TestStrictTenantWithoutSO_RefusesSOExclusiveOps(t *testing.T) {
	srv, _ := bindingServer(t, authtest.BindingTenantAdmin(), authmw.WithStrictSeparation(true))
	for _, op := range []struct{ path, body string }{
		{"/roles", `{"name":"reviewer","tenant_id":"` + authtest.BindingTenant + `","permissions":["kv:get"]}`},
		{"/roles/reconcile", `{"tenant_id":"` + authtest.BindingTenant + `"}`},
	} {
		if rec := serve(srv, http.MethodPost, op.path, op.body); rec.Code != http.StatusForbidden {
			t.Fatalf("POST %s with no SO enrolled = %d, want 403: %s", op.path, rec.Code, rec.Body.String())
		}
	}
}

// TestSOExclusive_PostureGatesEveryRoleOp holds REST's three SO-exclusive
// role operations (create role, per-tenant reconcile, all-tenants
// reconcile) to the exact posture gate (go-qrdb#1129): under strict
// separation an Admin without the SO role is refused with SO_ROLE_REQUIRED
// and an SO holding Admin with SO_ROLE_CONFLICT naming its tenant, both 403;
// a separate SO passes. Under the standard posture all three callers pass,
// the Admin keeping its SO duties.
func TestSOExclusive_PostureGatesEveryRoleOp(t *testing.T) {
	sys := tenantid.System
	ops := []struct {
		name string
		ok   int
		call func(*Server, context.Context) *httptest.ResponseRecorder
	}{
		{name: "create role", ok: http.StatusCreated, call: func(s *Server, ctx context.Context) *httptest.ResponseRecorder {
			req := httptest.NewRequest(http.MethodPost, "/roles",
				strings.NewReader(`{"name":"reviewer","tenant_id":"`+sys+`","permissions":["kv:get"]}`)).WithContext(ctx)
			rec := httptest.NewRecorder()
			s.handleCreateRole(rec, req)
			return rec
		}},
		{name: "reconcile built-in roles", ok: http.StatusOK, call: func(s *Server, ctx context.Context) *httptest.ResponseRecorder {
			req := httptest.NewRequest(http.MethodPost, "/roles/reconcile",
				strings.NewReader(`{"tenant_id":"`+sys+`"}`)).WithContext(ctx)
			rec := httptest.NewRecorder()
			s.handleReconcileRoles(rec, req)
			return rec
		}},
		{name: "reconcile every tenant", ok: http.StatusOK, call: func(s *Server, ctx context.Context) *httptest.ResponseRecorder {
			req := httptest.NewRequest(http.MethodPost, "/roles/reconcile/all-tenants", http.NoBody).WithContext(ctx)
			rec := httptest.NewRecorder()
			s.handleReconcileRolesAllTenants(rec, req)
			return rec
		}},
	}
	for _, strict := range []bool{true, false} {
		for _, op := range ops {
			callers := []struct {
				name       string
				roleNames  []string
				wantReason string
			}{
				{name: "admin without SO", roleNames: []string{role.RoleNameAdmin}, wantReason: auth.ReasonSORoleRequired},
				{name: "SO holding admin", roleNames: []string{role.RoleNameAdmin, role.RoleNameSO}, wantReason: auth.ReasonSORoleConflict},
				{name: "separate SO", roleNames: []string{role.RoleNameSO}},
			}
			for _, c := range callers {
				t.Run(op.name+"/"+c.name+"/strict="+strconv.FormatBool(strict), func(t *testing.T) {
					roles := authtest.BindingRoles(t)
					sysCtx := tenant.WithTenantID(context.Background(), sys)
					roleIDs := make([]string, 0, len(c.roleNames))
					for _, name := range c.roleNames {
						r, err := roles.GetRoleByName(sysCtx, sys, name)
						if err != nil {
							t.Fatalf("system %s role: %v", name, err)
						}
						roleIDs = append(roleIDs, r.ID)
					}
					mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithStrictSeparation(strict))
					srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
						WithRoleService(roles), WithTenantService(liveRESTTenants(t, "acme")),
						WithAuthMiddleware(mw))
					ctx := auth.WithIdentity(sysCtx, &auth.Identity{Subject: "system-caller", TenantID: sys, Roles: roleIDs})
					rec := op.call(srv, ctx)
					if !strict || c.wantReason == "" {
						if rec.Code != op.ok {
							t.Fatalf("status = %d, want %d: %s", rec.Code, op.ok, rec.Body.String())
						}
						return
					}
					if rec.Code != http.StatusForbidden {
						t.Fatalf("status = %d, want 403: %s", rec.Code, rec.Body.String())
					}
					var body errorResponse
					if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
						t.Fatalf("decode: %v", err)
					}
					if body.Code != c.wantReason {
						t.Fatalf("code = %q, want %q: %s", body.Code, c.wantReason, rec.Body.String())
					}
					if c.wantReason == auth.ReasonSORoleConflict {
						if got := auth.SORoleConflictFromMetadata(body.Metadata); got.TenantID != sys {
							t.Fatalf("conflict tenant = %q, want %q", got.TenantID, sys)
						}
					}
				})
			}
		}
	}
}
