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

// Tenant isolation on the tenant-administration surface, over a real QUIC
// connection.
//
// Every test drives a real QUIC server and client: the dispatch permission
// check, a REAL rbac.RBACAuthorizer over the REAL built-in roles and a REAL
// in-memory tenant service. The only double is the authenticator, standing in
// for the mTLS handshake.
//
// No build constraint: generateCredentialE2ETLS and credentialE2ERoundTrip
// (handlers_credentials_e2e_test.go) are unconstrained, and this surface ships
// in every build.

package quic

import (
	"crypto/tls"
	"encoding/json"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// isolationFixture is one started QUIC server holding the system tenant, acme
// and globex, with an acme Admin as the caller until as() rebinds it. Every change of
// globex's enrollment settings loses to another writer.
type isolationFixture struct {
	addr      string
	clientCfg *tls.Config
	tenants   *authtest.Tenants
	caller    *authtest.FixedAuthenticator
	// onboarding records the create a handler passes on; roles resolves the
	// caller's.
	onboarding *fakeTenantOnboarding
	roles      role.RoleServicer
}

func newIsolationFixture(t *testing.T, opts ...authmw.Option) *isolationFixture {
	t.Helper()
	tenants := authtest.NewTenants(t, tenantid.System, "acme", "globex")
	caller := authtest.NewFixedAuthenticator(authtest.AdminIdentity("acme", "acme-admin"))
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme", "globex")
	mw := authmw.New(rbac.New(roles), append([]authmw.Option{authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()), authmw.WithIsolationPolicyReader(tenants)}, opts...)...)

	// Mutual TLS, as in production: the QUIC server refuses a connection with
	// no client certificate before the authenticator is consulted.
	serverCfg, clientCfg := generateCredentialE2ETLS(t)
	serverCfg.ClientAuth = tls.RequireAnyClientCert
	clientCfg.Certificates = serverCfg.Certificates
	onboarding := &fakeTenantOnboarding{tenants: tenants}
	srv := NewServer(nil, nil, "127.0.0.1:0",
		WithTLS(serverCfg), WithTenantService(tenants), WithTenantOnboarding(onboarding),
		WithTenantEnrollment(servicetest.NewTenantEnrollment(t, tenants, nil, "globex")),
		WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(srv.Stop)
	return &isolationFixture{addr: srv.Addr(), clientCfg: clientCfg, tenants: tenants, caller: caller, onboarding: onboarding, roles: roles}
}

func (f *isolationFixture) as(id *auth.Identity) { f.caller.Set(id) }

func (f *isolationFixture) operator() { f.as(authtest.AdminIdentity(tenantid.System, "root")) }

// call sends one frame and returns its status and payload.
func (f *isolationFixture) call(t *testing.T, method string, req proto.Message) (uint16, []byte) {
	t.Helper()
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatalf("marshal %s: %v", method, err)
	}
	return credentialE2ERoundTrip(t, f.addr, f.clientCfg, method, payload)
}

func wantStatus(t *testing.T, what string, got, want uint16) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = status %d, want %d", what, got, want)
	}
}

// byIDFrames returns the tenant-by-id frames against id.
func byIDFrames(id string) []struct {
	name, method string
	req          proto.Message
} {
	return []struct {
		name, method string
		req          proto.Message
	}{
		{"get", "tenant.Get", &pb.TenantGetRequest{Id: id}},
		{"update", "tenant.Update", &pb.TenantUpdateRequest{Id: id, Name: "pwned"}},
		{"quotas", "tenant.UpdateQuotas", &pb.TenantUpdateQuotasRequest{Id: id, Quotas: &pb.TenantQuotas{MaxDatabases: new(int64(1000))}}},
		{"entitlements", "tenant.UpdateEntitlements", &pb.TenantUpdateEntitlementsRequest{Id: id, Entitlements: &pb.TenantEntitlements{AllowDedicatedWal: true}}},
		{"delete", "tenant.Delete", &pb.TenantDeleteRequest{Id: id}},
	}
}

// unchanged fails unless id still exists with its original name and no plan.
func (f *isolationFixture) unchanged(t *testing.T, id string) {
	t.Helper()
	got, err := f.tenants.GetTenant(t.Context(), id)
	if err != nil {
		t.Fatalf("%s after a refused frame: %v", id, err)
	}
	if got.Name != id || got.Quotas != nil || got.Entitlements != nil || got.IsolationType != tenant.IsolationPrefix {
		t.Fatalf("a refused frame changed %s: %+v", id, got)
	}
}

func TestTenantIsolation_TenantAdminCannotActOnAnotherTenant(t *testing.T) {
	for _, fr := range byIDFrames("globex") {
		t.Run(fr.name, func(t *testing.T) {
			f := newIsolationFixture(t)
			status, _ := f.call(t, fr.method, fr.req)
			wantStatus(t, "acme admin "+fr.name+" globex", status, wire.StatusPermissionDenied)
			f.unchanged(t, "globex")
		})
	}
}

func TestTenantIsolation_TenantAdminCannotChangeItsOwnPlan(t *testing.T) {
	for _, fr := range []struct {
		name, method string
		req          proto.Message
	}{
		{"quotas", "tenant.UpdateQuotas", &pb.TenantUpdateQuotasRequest{Id: "acme", Quotas: &pb.TenantQuotas{MaxDatabases: new(int64(1000))}}},
		{"entitlements", "tenant.UpdateEntitlements", &pb.TenantUpdateEntitlementsRequest{Id: "acme", Entitlements: &pb.TenantEntitlements{AllowDedicatedWal: true}}},
		{"isolation", "tenant.Update", &pb.TenantUpdateRequest{Id: "acme", IsolationType: string(tenant.IsolationBarrier)}},
	} {
		t.Run(fr.name, func(t *testing.T) {
			f := newIsolationFixture(t)
			status, _ := f.call(t, fr.method, fr.req)
			wantStatus(t, "acme admin setting acme's "+fr.name, status, wire.StatusPermissionDenied)
			f.unchanged(t, "acme")
		})
	}
}

// TestTenantIsolation_APlanOnCreateNeedsSetPlan: a system-tenant operator who
// may create tenants names a plan only with tenants:set_plan; refused, nothing
// reaches the tenant service.
func TestTenantIsolation_APlanOnCreateNeedsSetPlan(t *testing.T) {
	f := newIsolationFixture(t)
	creator := authtest.CustomRole(t, f.roles, tenantid.System, "creator", permission.TenantsCreate, permission.TenantsCreateCross)
	f.as(&auth.Identity{Subject: "creator", TenantID: tenantid.System, Roles: []string{creator}})
	req := &pb.TenantCreateRequest{Id: "initech", Name: "Initech", AdminUsername: "admin", Plan: "team"}
	status, _ := f.call(t, "tenant.Create", req)
	wantStatus(t, "a plan without tenants:set_plan", status, wire.StatusPermissionDenied)
	if f.onboarding.gotReq != nil {
		t.Fatalf("a refused create reached the tenant service: %+v", f.onboarding.gotReq)
	}
	status, _ = f.call(t, "tenant.Create", &pb.TenantCreateRequest{Id: "hooli", Name: "Hooli", AdminUsername: "admin"})
	wantStatus(t, "the same caller naming no plan", status, wire.StatusOK)
	f.operator()
	status, _ = f.call(t, "tenant.Create", req)
	wantStatus(t, "a plan with tenants:set_plan", status, wire.StatusOK)
	if f.onboarding.gotReq == nil || f.onboarding.gotReq.Plan != "team" {
		t.Fatalf("the tenant service received %+v, want the plan team", f.onboarding.gotReq)
	}
}

func TestTenantIsolation_TenantAdminServedOnItsOwnTenant(t *testing.T) {
	f := newIsolationFixture(t)
	status, _ := f.call(t, "tenant.Get", &pb.TenantGetRequest{Id: "acme"})
	wantStatus(t, "acme admin get acme", status, wire.StatusOK)
	status, _ = f.call(t, "tenant.Update", &pb.TenantUpdateRequest{Id: "acme", Name: "Acme Corp"})
	wantStatus(t, "acme admin renaming acme", status, wire.StatusOK)
}

// TestTenantRegistration_SetThenGet drives tenant.SetRegistration and
// tenant.GetRegistration through the authorizing server: acme's admin opens
// acme's registration and reads it back; a server built without the
// registration service resolves "inherit" to invite_only.
func TestTenantRegistration_SetThenGet(t *testing.T) {
	f := newIsolationFixture(t)
	status, body := f.call(t, "tenant.GetRegistration", &pb.TenantGetRegistrationRequest{Id: "acme"})
	wantStatus(t, "acme admin reads acme's registration", status, wire.StatusOK)
	var got pb.TenantRegistrationResponse
	if err := proto.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.GetMode() != string(tenant.RegistrationModeInherit) || got.GetEffective() != string(tenant.RegistrationModeInviteOnly) {
		t.Fatalf("initial registration = %v, want inherit/invite_only", &got)
	}

	status, body = f.call(t, "tenant.SetRegistration", &pb.TenantSetRegistrationRequest{Id: "acme", Mode: string(tenant.RegistrationModeOpen)})
	wantStatus(t, "acme admin opens acme's registration", status, wire.StatusOK)
	if err := proto.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.GetTenantId() != "acme" || got.GetMode() != string(tenant.RegistrationModeOpen) || got.GetEffective() != string(tenant.RegistrationModeOpen) {
		t.Fatalf("after set = %v, want acme open/open", &got)
	}

	status, _ = f.call(t, "tenant.SetRegistration", &pb.TenantSetRegistrationRequest{Id: "acme"})
	wantStatus(t, "set with no mode", status, wire.StatusInvalidArgument)
}

// TestTenantRegistration_TenantAdminCannotSetAnotherTenants proves the
// self-scoped tenants:set_registration does not reach globex.
func TestTenantRegistration_TenantAdminCannotSetAnotherTenants(t *testing.T) {
	f := newIsolationFixture(t)
	status, _ := f.call(t, "tenant.SetRegistration", &pb.TenantSetRegistrationRequest{Id: "globex", Mode: string(tenant.RegistrationModeOpen)})
	wantStatus(t, "acme admin opening globex", status, wire.StatusPermissionDenied)
	f.unchanged(t, "globex")
	if got, err := f.tenants.GetTenant(t.Context(), "globex"); err != nil || got.RegistrationMode != "" {
		t.Fatalf("globex after a refused frame: mode %q, err %v", got.RegistrationMode, err)
	}
}

func TestTenantIsolation_PlatformOperatorSetsAPlanAndCreates(t *testing.T) {
	f := newIsolationFixture(t)
	f.operator()
	status, _ := f.call(t, "tenant.UpdateQuotas", &pb.TenantUpdateQuotasRequest{Id: "acme", Quotas: &pb.TenantQuotas{MaxDatabases: new(int64(1000))}})
	wantStatus(t, "operator setting acme's quotas", status, wire.StatusOK)
	status, _ = f.call(t, "tenant.UpdateEntitlements", &pb.TenantUpdateEntitlementsRequest{Id: "acme", Entitlements: &pb.TenantEntitlements{AllowDedicatedWal: true}})
	wantStatus(t, "operator granting acme entitlements", status, wire.StatusOK)
	status, _ = f.call(t, "tenant.Create", &pb.TenantCreateRequest{Id: "initech", Name: "initech"})
	wantStatus(t, "operator creating a tenant", status, wire.StatusOK)

	got, err := f.tenants.GetTenant(t.Context(), "acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if got.Quotas == nil || *got.Quotas.MaxDatabases != 1000 || got.Entitlements == nil || !got.Entitlements.AllowDedicatedWAL {
		t.Fatalf("the operator's plan did not reach acme: %+v", got)
	}
}

func TestTenantIsolation_IsolationChangeRefusedWhileTenantHoldsData(t *testing.T) {
	f := newIsolationFixture(t)
	f.operator()
	req := &pb.TenantUpdateRequest{Id: "acme", IsolationType: string(tenant.IsolationVolume)}
	f.tenants.HoldsData(t, true)
	status, _ := f.call(t, "tenant.Update", req)
	wantStatus(t, "operator changing a data-bearing tenant's isolation", status, wire.StatusFailedPrecondition)
	f.unchanged(t, "acme")
	f.tenants.HoldsData(t, false)
	status, _ = f.call(t, "tenant.Update", req)
	wantStatus(t, "operator changing an empty tenant's isolation", status, wire.StatusOK)
}

func TestTenantIsolation_TenantAdminCannotCreateATenant(t *testing.T) {
	f := newIsolationFixture(t)
	status, _ := f.call(t, "tenant.Create", &pb.TenantCreateRequest{Id: "initech", Name: "initech"})
	wantStatus(t, "acme admin create", status, wire.StatusPermissionDenied)
	if _, err := f.tenants.GetTenant(t.Context(), "initech"); err == nil {
		t.Fatal("a refused create left a tenant behind")
	}
}

func listedTenantIDs(t *testing.T, f *isolationFixture) []string {
	t.Helper()
	status, payload := credentialE2ERoundTrip(t, f.addr, f.clientCfg, "tenant.List", nil)
	wantStatus(t, "list", status, wire.StatusOK)
	var resp pb.TenantListResponse
	if err := proto.Unmarshal(payload, &resp); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	ids := make([]string, len(resp.GetTenants()))
	for i, tr := range resp.GetTenants() {
		ids[i] = tr.GetId()
	}
	return ids
}

func TestTenantIsolation_ListShowsATenantAdminOnlyItsOwnTenant(t *testing.T) {
	f := newIsolationFixture(t)
	if ids := listedTenantIDs(t, f); len(ids) != 1 || ids[0] != "acme" {
		t.Fatalf("acme admin listed %v, want [acme]", ids)
	}
	f.operator()
	if ids := listedTenantIDs(t, f); len(ids) != 3 {
		t.Fatalf("operator listed %v, want all three tenants", ids)
	}
}

func TestTenantIsolation_SlashInTenantIDIsInvalidArgument(t *testing.T) {
	f := newIsolationFixture(t)
	f.operator()
	for _, fr := range byIDFrames("acme/evil") {
		status, _ := f.call(t, fr.method, fr.req)
		wantStatus(t, fr.name+" acme/evil", status, wire.StatusInvalidArgument)
	}
	status, _ := f.call(t, "tenant.Create", &pb.TenantCreateRequest{Id: "acme/evil", Name: "x"})
	wantStatus(t, "create acme/evil", status, wire.StatusInvalidArgument)
}

// TestTenantIsolation_SealedWindowHonoursTheUnsealRateLimit: the sealed
// window admits a tenant's own role-less identity to unseal, but it must not
// admit it past the limiter. Before the fix the second unseal reached the
// service.
func TestTenantIsolation_SealedWindowHonoursTheUnsealRateLimit(t *testing.T) {
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	f := newIsolationFixture(t,
		authmw.WithRateLimiter(limiter),
		authmw.WithRateLimitPolicies(authtest.OneToken(permission.TenantBarrierUnseal)))
	f.as(authtest.SealedIdentity("acme", "acme-admin"))

	payload, err := json.Marshal(quicTenantBarrierUnsealRequest{TenantID: "acme", Key: []byte("key")})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	status, _ := credentialE2ERoundTrip(t, f.addr, f.clientCfg, "tenant.BarrierUnseal", payload)
	wantStatus(t, "first unseal", status, wire.StatusOK)
	status, _ = credentialE2ERoundTrip(t, f.addr, f.clientCfg, "tenant.BarrierUnseal", payload)
	wantStatus(t, "second unseal", status, wire.StatusResourceExhausted)
	if n := f.tenants.Unseals(); n != 1 {
		t.Fatalf("unseals reaching the service = %d, want 1", n)
	}
}
