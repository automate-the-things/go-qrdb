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

package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// managedLogin is svcLogin managed, holding acme's Admin role, admitted on
// transports.
func managedLogin(transports ...string) auth.ServiceLogin {
	login := svcLogin
	login.Managed = true
	login.RoleIDs = []string{role.SystemRoleID("acme", role.RoleNameAdmin)}
	login.Transports = transports
	return login
}

// svcMiddleware admits every request as login's service principal.
func svcMiddleware(t *testing.T, login auth.ServiceLogin, opts ...Option) *AuthMiddleware {
	t.Helper()
	return dlgMiddleware(t, &mockAuthenticator{name: "mtls", identity: authtest.ServiceIdentity(t, login)}, opts...)
}

// streamOf is a server stream that carries ctx and nothing else.
type streamOf struct {
	grpc.ServerStream
	ctx context.Context
}

func (s streamOf) Context() context.Context { return s.ctx }

const listRolesMethod = "/qrdb.v1.QRDBService/ListRoles"

// transportCalls sends one role listing through the middleware of each listener.
// Each returns nil when the request reached its handler.
var transportCalls = map[string]func(m *AuthMiddleware) error{
	"grpc":        func(m *AuthMiddleware) error { return unaryCall(m, TransportGRPC) },
	"unix":        func(m *AuthMiddleware) error { return unaryCall(m, TransportUnix) },
	"grpc stream": func(m *AuthMiddleware) error { return streamCall(m, TransportGRPC) },
	"unix stream": func(m *AuthMiddleware) error { return streamCall(m, TransportUnix) },
	"quic": func(m *AuthMiddleware) error {
		_, err := m.AuthenticateQUIC(context.Background())
		return err
	},
	"rest": func(m *AuthMiddleware) error {
		w := httptest.NewRecorder()
		next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		routes := NewRESTRouteRegistry()
		routes.Register(http.MethodGet, "/v1/roles", permission.RolesList)
		m.RESTMiddleware(routes, next).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/roles", http.NoBody))
		switch w.Code {
		case http.StatusOK:
			return nil
		case http.StatusForbidden:
			return auth.ErrUnauthorized
		}
		return errors.New(w.Body.String())
	},
	"mcp": func(m *AuthMiddleware) error {
		_, _, err := m.Authenticate(WithTransport(context.Background(), TransportMCP))
		return err
	},
}

func unaryCall(m *AuthMiddleware, transport Transport) error {
	_, err := UnaryInterceptorOn(m, transport, nil)(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: listRolesMethod},
		func(context.Context, any) (any, error) { return nil, nil })
	return denial(err)
}

func streamCall(m *AuthMiddleware, transport Transport) error {
	return denial(StreamInterceptorOn(m, transport, nil)(nil, streamOf{ctx: context.Background()}, &grpc.StreamServerInfo{FullMethod: listRolesMethod},
		func(any, grpc.ServerStream) error { return nil }))
}

func denial(err error) error {
	if status.Code(err) == codes.PermissionDenied {
		return auth.ErrUnauthorized
	}
	return err
}

func transportOf(call string) string {
	for _, t := range auth.ServiceTransports() {
		if len(call) >= len(t) && call[:len(t)] == t {
			return t
		}
	}
	return ""
}

// TestManagedService_AdmittedOnlyOnItsTransports: on each transport the
// principal is served when its creator named that transport, and refused, on
// the record, when the creator named every other one or none.
func TestManagedService_AdmittedOnlyOnItsTransports(t *testing.T) {
	for name, call := range transportCalls {
		own := transportOf(name)
		others := slices.DeleteFunc(auth.ServiceTransports(), func(s string) bool { return s == own })
		t.Run(name, func(t *testing.T) {
			if err := call(svcMiddleware(t, managedLogin(own), WithAuditLogger(&mockAuditLogger{}))); err != nil {
				t.Fatalf("on the transport its creator named: %v", err)
			}
			unmanaged := managedLogin()
			unmanaged.Managed = false
			if err := call(svcMiddleware(t, unmanaged, WithAuditLogger(&mockAuditLogger{}))); err != nil {
				t.Fatalf("not managed: %v", err)
			}
			for _, transports := range [][]string{others, nil} {
				logger := &mockAuditLogger{}
				if err := call(svcMiddleware(t, managedLogin(transports...), WithAuditLogger(logger))); !errors.Is(err, auth.ErrUnauthorized) {
					t.Fatalf("admitted on %v: err = %v, want ErrUnauthorized", transports, err)
				}
				if len(logger.entries) != 1 {
					t.Fatalf("%d audit entries, want the refusal only", len(logger.entries))
				}
				e := logger.entries[0]
				if e.Result != audit.ResultDenied || e.TenantID != "acme" || e.Metadata[servicePrincipalAuditKey] != "sp-1" || e.Metadata[admitTransportAuditKey] != own {
					t.Fatalf("audit entry = %+v, want the refusal on %s", e, own)
				}
			}
		})
	}
}

// TestManagedService_RefusedOnAnUnnamedTransport: a listener that does not
// name itself admits no managed principal, whatever its record says, and the
// refusal is typed.
func TestManagedService_RefusedOnAnUnnamedTransport(t *testing.T) {
	m := svcMiddleware(t, managedLogin(append(auth.ServiceTransports(), "")...), WithAuditLogger(&mockAuditLogger{}))
	_, id, err := m.Authenticate(context.Background())
	var refusal *auth.ServiceTransportError
	if !errors.As(err, &refusal) || refusal.PrincipalID != "sp-1" || refusal.Transport != "" || id != nil {
		t.Fatalf("id = %+v, err = %v, want ServiceTransportError", id, err)
	}
}

// TestManagedService_RefusalThatCannotBeRecorded: the failed record is the
// answer, and the principal stays refused.
func TestManagedService_RefusalThatCannotBeRecorded(t *testing.T) {
	m := svcMiddleware(t, managedLogin(), WithAuditLogger(&mockAuditLogger{err: errors.New("audit down")}))
	_, id, err := m.Authenticate(WithTransport(context.Background(), TransportGRPC))
	var gate *audit.GateError
	if !errors.As(err, &gate) || id != nil {
		t.Fatalf("id = %+v, err = %v, want GateError", id, err)
	}
}

// TestService_HoldsTheRolesOfItsRecord: the roles bound to the record decide,
// here and on a node the request is forwarded to, and not even Admin makes a
// service its tenant's owner.
func TestService_HoldsTheRolesOfItsRecord(t *testing.T) {
	login := managedLogin("grpc")
	accepts := svcMiddleware(t, login, WithAuditLogger(&mockAuditLogger{}))
	ctx, id, err := accepts.Authenticate(WithTransport(context.Background(), TransportGRPC))
	if err != nil {
		t.Fatal(err)
	}
	check := func(ctx context.Context, m *AuthMiddleware, id *auth.Identity) {
		t.Helper()
		if !slices.Equal(id.Roles, login.RoleIDs) || id.TenantOwner {
			t.Fatalf("roles = %v, owner = %v, want the record's roles and no owner", id.Roles, id.TenantOwner)
		}
		if err := m.authorize(ctx, id, permission.RolesList); err != nil {
			t.Fatalf("role listing under the Admin role: %v", err)
		}
	}
	check(ctx, accepts, id)

	// The leader serves the forwarded request though the link between the
	// nodes is QUIC and the creator named gRPC only.
	n := newDLGNode(t)
	leader := dlgMiddleware(t, &mockAuthenticator{name: "mtls", err: auth.ErrNoPeerCertificate},
		WithServiceCredentials(&authtest.Services{Logins: map[string]auth.ServiceLogin{login.CredentialID: login}}), WithAuditLogger(&mockAuditLogger{}))
	fctx, err := n.forward(t, leader, n.assertion(authtest.ServiceIdentity(t, login)))
	if err != nil {
		t.Fatalf("forwarded: %v", err)
	}
	check(fctx, leader, auth.IdentityFromContext(fctx))
}

// TestServiceRoleBinding holds a role binding of a service principal to what
// assigning the role to an account needs.
func TestServiceRoleBinding(t *testing.T) {
	f := newSORoleFixture(t)
	real := newTestMiddleware(dlgMiddleware(t, &mockAuthenticator{name: "mtls"}).Authorizer(), WithRoleResolver(f.roles))
	asService := func(id string) context.Context {
		login := svcLogin
		login.PrincipalID = id
		who := authtest.ServiceIdentity(t, login)
		who.Roles = []string{f.admin}
		return tenant.WithTenantID(auth.WithIdentity(context.Background(), who), "acme")
	}
	for name, tc := range map[string]struct {
		m             *AuthMiddleware
		ctx           context.Context
		tenant, role  string
		before, after []string
		check         func(t *testing.T, err error)
	}{
		"admin binds":                      {m: real, ctx: f.caller(f.admin), role: f.userRole, after: []string{f.userRole}, check: wantNoError},
		"no roles:assign":                  {m: real, ctx: f.caller(f.userRole), role: f.userRole, after: []string{f.userRole}, check: wantUnauthorized},
		"another tenant's admin":           {m: real, ctx: f.caller(f.admin), tenant: "globex", role: f.userRole, after: []string{f.userRole}, check: wantUnauthorized},
		"a role of another tenant":         {m: real, ctx: f.caller(f.admin), role: f.sysSO, after: []string{f.sysSO}, check: wantAnyError},
		"admin binds SO, strict":           {m: f.mw, ctx: f.caller(f.admin), role: f.so, after: []string{f.so}, check: wantErrorAs[*auth.SORoleRequiredError]},
		"a service binds to another":       {m: real, ctx: asService("sp-2"), role: f.userRole, after: []string{f.userRole}, check: wantNoError},
		"no RBAC still validates the role": {ctx: f.caller(), role: "019f0000-0000-7000-8000-000000000000", check: wantAnyError},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.tenant == "" {
				tc.tenant = "acme"
			}
			tc.check(t, tc.m.ServiceRoleBinding(f.roles, "sp-1")(tc.ctx, tc.tenant, tc.role, tc.before, tc.after))
		})
	}
}

// TestServiceRoleUnbinding holds the removal of a role from a service
// principal to what removing it from an account needs.
func TestServiceRoleUnbinding(t *testing.T) {
	f := newSORoleFixture(t)
	real := newTestMiddleware(dlgMiddleware(t, &mockAuthenticator{name: "mtls"}).Authorizer(), WithRoleResolver(f.roles))
	agent := role.SystemRoleID("acme", role.RoleNameTenantAgent)
	for name, tc := range map[string]struct {
		m      *AuthMiddleware
		ctx    context.Context
		role   string
		before []string
		check  func(t *testing.T, err error)
	}{
		"admin unbinds":              {m: real, ctx: f.caller(f.admin), role: f.userRole, before: []string{f.userRole}, check: wantNoError},
		"no roles:unassign":          {m: real, ctx: f.caller(f.userRole), role: f.userRole, before: []string{f.userRole}, check: wantUnauthorized},
		"tenant-agent, a built-in":   {m: f.mw, ctx: f.caller(agent), role: f.userRole, before: []string{f.userRole}, check: wantErrorAs[*role.TenantAgentBuiltInRoleError]},
		"admin unbinds SO, strict":   {m: f.mw, ctx: f.caller(f.admin), role: f.so, before: []string{f.so}, check: wantErrorAs[*auth.SORoleRequiredError]},
		"no RBAC authorizes nothing": {ctx: f.caller(), role: f.userRole, before: []string{f.userRole}, check: wantNoError},
	} {
		t.Run(name, func(t *testing.T) {
			tc.check(t, tc.m.ServiceRoleUnbinding()(tc.ctx, "acme", tc.role, tc.before, nil))
		})
	}
}

func wantUnauthorized(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("err = %v, want ErrUnauthorized", err)
	}
}

func wantAnyError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("admitted, want refused")
	}
}
