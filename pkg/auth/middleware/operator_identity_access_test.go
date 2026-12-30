package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

type fakeIsolationPolicy struct {
	floor   tenant.ClusterIsolationPolicy
	tenants map[string]*tenant.TenantInfo
	// getErr and floorErr, when set, are the store failures GetTenant and
	// ClusterIsolationPolicy return.
	getErr   error
	floorErr error
}

func (f *fakeIsolationPolicy) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	info, ok := f.tenants[id]
	if !ok {
		return nil, errors.New("tenant not found")
	}
	return info, nil
}

func (f *fakeIsolationPolicy) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	if f.floorErr != nil {
		return "", f.floorErr
	}
	return f.floor, nil
}

func policyFixture(floor tenant.ClusterIsolationPolicy, acmePolicy tenant.TenantIsolationPolicy) *fakeIsolationPolicy {
	return &fakeIsolationPolicy{
		floor: floor,
		tenants: map[string]*tenant.TenantInfo{
			"acme":   {ID: "acme", IsolationType: tenant.IsolationRaft, IsolationPolicy: acmePolicy},
			"globex": {ID: "globex", IsolationType: tenant.IsolationPrefix},
		},
	}
}

// sinkTenantTrail is a tenant trail recording into a mockAuditLogger, so a
// test reads both trails' records in one place; it fails as the sink does.
type sinkTenantTrail struct{ sink *mockAuditLogger }

func (s sinkTenantTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	md := map[string]string{}
	for k, v := range ev.Attributes {
		md[k], _ = v.(string)
	}
	return s.sink.Log(ctx, &audit.Entry{
		Timestamp: ev.Timestamp, Subject: ev.Actor, TenantID: ev.TenantID,
		Action: ev.Action, Resource: ev.Resource, Result: ev.Outcome, Metadata: md,
	})
}

func (sinkTenantTrail) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return &audit.Page{}, nil
}

func (sinkTenantTrail) Close() error { return nil }

// withOperatorTrails wires sink as the platform trail and, through
// sinkTenantTrail, as the tenant trail.
func withOperatorTrails(sink *mockAuditLogger) Option {
	return func(m *AuthMiddleware) {
		WithAuditLogger(sink)(m)
		WithOperatorAccessTenantTrail(sinkTenantTrail{sink: sink})(m)
	}
}

// failingTenantTrail is a tenant trail that refuses every write, as a
// sealed or unavailable home group does.
type failingTenantTrail struct{ emits int }

func (f *failingTenantTrail) Emit(context.Context, audit.AuditEvent) error {
	f.emits++
	return errors.New("tenant home group sealed")
}

func (*failingTenantTrail) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return nil, errors.New("tenant home group sealed")
}

func (*failingTenantTrail) Close() error { return nil }

// The platform trail writing is not enough: an operator access the target
// tenant's own trail refuses is refused, and nothing of it is written into
// the platform decision log under the tenant's name.
func TestOperatorIdentityAccess_TenantTrailFailureRefuses(t *testing.T) {
	platform := &mockAuditLogger{}
	trail := &failingTenantTrail{}
	m := builtInMiddleware(t, WithAuditLogger(platform), WithOperatorAccessTenantTrail(trail),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersReadTenant)
	var unaudited *OperatorAccessUnauditedError
	if !errors.As(err, &unaudited) || unaudited.Trail != "tenant" {
		t.Fatalf("access whose tenant trail refuses = %v, want *OperatorAccessUnauditedError for the tenant trail", err)
	}
	if trail.emits != 1 {
		t.Fatalf("tenant trail took %d writes, want 1", trail.emits)
	}
	if len(platform.entries) != 1 || platform.entries[0].TenantID != tenantid.Normalize(tenantid.System) {
		t.Fatalf("platform log = %+v, want the one platform record", platform.entries)
	}
}

// A middleware given no tenant trail refuses operator access rather than
// recording it in the platform log alone.
func TestOperatorIdentityAccess_NoTenantTrailRefuses(t *testing.T) {
	m := builtInMiddleware(t, WithAuditLogger(&mockAuditLogger{}),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersReadTenant)
	var unaudited *OperatorAccessUnauditedError
	if !errors.As(err, &unaudited) || unaudited.Trail != "tenant" {
		t.Fatalf("access with no tenant trail = %v, want *OperatorAccessUnauditedError for the tenant trail", err)
	}
}

func operatorCtx() context.Context {
	return as(authtest.AdminIdentity(tenantid.System, "operator"))
}

// wantBothTrails asserts one record in the platform trail and one in acme's.
func wantBothTrails(t *testing.T, sink *mockAuditLogger, target, result string) {
	t.Helper()
	if len(sink.entries) != 2 {
		t.Fatalf("wrote %d audit records, want 2 (platform + tenant)", len(sink.entries))
	}
	trails := map[string]bool{}
	for _, e := range sink.entries {
		if e.Action != OperatorIdentityAccessAction || e.Result != result || e.Subject != "operator" {
			t.Fatalf("record %+v, want action %q result %q subject operator", e, OperatorIdentityAccessAction, result)
		}
		if e.Metadata[OperatorAccessTargetMetadataKey] != target {
			t.Fatalf("record names target %q, want %q", e.Metadata[OperatorAccessTargetMetadataKey], target)
		}
		trails[e.TenantID] = true
	}
	if !trails[tenantid.Normalize(tenantid.System)] || !trails[target] {
		t.Fatalf("records went to trails %v, want the platform trail and %q", trails, target)
	}
}

func TestOperatorIdentityAccess_OperatorAccessAllowsAndAuditsBothTrails(t *testing.T) {
	for _, perm := range []permission.Permission{
		permission.UsersReadTenant, permission.UsersWriteTenant,
		permission.RolesReadTenant, permission.RolesWriteTenant,
	} {
		sink := &mockAuditLogger{}
		m := builtInMiddleware(t, withOperatorTrails(sink),
			WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
		ctx, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", perm)
		if err != nil {
			t.Fatalf("%s under operator-access = %v, want admitted", perm, err)
		}
		if got := tenant.FromContext(ctx); got != "acme" {
			t.Fatalf("%s: context bound to %q, want acme", perm, got)
		}
		wantBothTrails(t, sink, "acme", audit.ResultSuccess)
	}
}

func TestOperatorIdentityAccess_StrictTenantRefusedAndAudited(t *testing.T) {
	sink := &mockAuditLogger{}
	m := builtInMiddleware(t, withOperatorTrails(sink),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyStrict)))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersReadTenant)
	var refused *OperatorAccessRefusedError
	if !errors.As(err, &refused) || refused.TenantID != "acme" {
		t.Fatalf("read of a strict tenant = %v, want *OperatorAccessRefusedError for acme", err)
	}
	if ClassifyAuthError(err) != AuthFailureUnauthorized {
		t.Fatalf("refusal classified %v, want unauthorized", ClassifyAuthError(err))
	}
	wantBothTrails(t, sink, "acme", audit.ResultDenied)
}

func TestOperatorIdentityAccess_StrictFloorRefusesInheritingTenant(t *testing.T) {
	sink := &mockAuditLogger{}
	m := builtInMiddleware(t, withOperatorTrails(sink),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit)))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersWriteTenant)
	var refused *OperatorAccessRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("write under a strict floor = %v, want *OperatorAccessRefusedError", err)
	}
}

// A strict cluster floor governs a shared (prefix) tenant as it governs an
// isolated one (owner, ruling 1873 item 7): the operator is refused the
// prefix tenant's identity records under a strict floor, and admitted under
// the default (unset) and operator-access floors.
func TestOperatorIdentityAccess_PrefixTenantGovernedByFloor(t *testing.T) {
	t.Run("strict floor refuses", func(t *testing.T) {
		for _, perm := range []permission.Permission{permission.UsersReadTenant, permission.UsersWriteTenant} {
			sink := &mockAuditLogger{}
			m := builtInMiddleware(t, withOperatorTrails(sink),
				WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit)))
			_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "globex", perm)
			var refused *OperatorAccessRefusedError
			if !errors.As(err, &refused) || refused.TenantID != "globex" || refused.Policy != tenant.ClusterIsolationPolicyStrict {
				t.Fatalf("%s of a prefix tenant under a strict floor = %v, want *OperatorAccessRefusedError{globex, strict}", perm, err)
			}
			if ClassifyAuthError(err) != AuthFailureUnauthorized {
				t.Fatalf("refusal classified %v, want unauthorized", ClassifyAuthError(err))
			}
			wantBothTrails(t, sink, "globex", audit.ResultDenied)
		}
	})
	for _, floor := range []tenant.ClusterIsolationPolicy{tenant.ClusterIsolationPolicyUnset, tenant.ClusterIsolationPolicyOperatorAccess} {
		t.Run("floor "+string(floor)+" admits", func(t *testing.T) {
			sink := &mockAuditLogger{}
			m := builtInMiddleware(t, withOperatorTrails(sink),
				WithIsolationPolicyReader(policyFixture(floor, tenant.TenantIsolationPolicyInherit)))
			if _, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "globex", permission.UsersReadTenant); err != nil {
				t.Fatalf("read of a prefix tenant under floor %q = %v, want admitted", floor, err)
			}
			wantBothTrails(t, sink, "globex", audit.ResultSuccess)
		})
	}
}

func TestOperatorIdentityAccess_TenantAdminRefused(t *testing.T) {
	sink := &mockAuditLogger{}
	m := builtInMiddleware(t, withOperatorTrails(sink),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
	ctx := as(authtest.AdminIdentity("globex", "globex-admin"))
	if _, err := m.AuthorizeOperatorIdentityAccess(ctx, "acme", permission.UsersReadTenant); err == nil {
		t.Fatal("a tenant admin reached another tenant's users, want refused (ScopeCross)")
	}
	wantPlatformTrailOnly(t, sink, "globex", "acme")
}

// wantPlatformTrailOnly asserts that a refused access was recorded once, as
// Denied, in the platform trail of the caller's tenant, and that nothing was
// written to the target tenant's trail.
func wantPlatformTrailOnly(t *testing.T, sink *mockAuditLogger, callerTenant, target string) {
	t.Helper()
	if len(sink.entries) != 1 {
		t.Fatalf("wrote %d audit records, want 1 (the platform trail only)", len(sink.entries))
	}
	e := sink.entries[0]
	if e.Action != OperatorIdentityAccessAction || e.Result != audit.ResultDenied {
		t.Fatalf("record %+v, want action %q result %q", e, OperatorIdentityAccessAction, audit.ResultDenied)
	}
	if e.TenantID != tenantid.Normalize(callerTenant) || e.Metadata[OperatorAccessTargetMetadataKey] != target {
		t.Fatalf("record in trail %q naming %q, want the platform trail %q naming %q",
			e.TenantID, e.Metadata[OperatorAccessTargetMetadataKey], tenantid.Normalize(callerTenant), target)
	}
}

// A caller without the tenant-qualified permission writes nothing to the
// trail of the tenant it names, for any of the four permissions and whether
// that tenant exists or not: each refusal is a platform-trail record only, so
// no caller can add records (and raft proposals) to another tenant's chain.
func TestOperatorIdentityAccess_RefusalWithoutPermissionSkipsTenantTrail(t *testing.T) {
	for _, target := range []string{"acme", "no-such-tenant"} {
		for _, perm := range []permission.Permission{
			permission.UsersReadTenant, permission.UsersWriteTenant,
			permission.RolesReadTenant, permission.RolesWriteTenant,
		} {
			sink := &mockAuditLogger{}
			m := builtInMiddleware(t, withOperatorTrails(sink),
				WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyStrict)))
			ctx := as(authtest.AdminIdentity("globex", "globex-admin"))
			if _, err := m.AuthorizeOperatorIdentityAccess(ctx, target, perm); err == nil {
				t.Fatalf("globex admin %s on %s admitted, want refused", perm, target)
			}
			wantPlatformTrailOnly(t, sink, "globex", target)
		}
	}
}

// An operator that holds the permission but names a tenant that does not
// exist is refused as unresolved, recorded on the platform trail only.
func TestOperatorIdentityAccess_UnknownTenantSkipsTenantTrail(t *testing.T) {
	sink := &mockAuditLogger{}
	m := builtInMiddleware(t, withOperatorTrails(sink),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "no-such-tenant", permission.UsersReadTenant)
	var unresolved *OperatorAccessUnresolvedError
	if !errors.As(err, &unresolved) {
		t.Fatalf("access to a tenant that does not exist = %v, want *OperatorAccessUnresolvedError", err)
	}
	wantPlatformTrailOnly(t, sink, tenantid.System, "no-such-tenant")
}

// A tenant-local identity whose custom role grants the tenant-qualified
// permissions is still refused another tenant's identity records: they are
// ScopeCross, which the authorizer admits only for a system-tenant identity.
// The same role on a system-tenant identity is admitted, so the refusal is
// the scope rule, not a missing grant.
func TestOperatorIdentityAccess_CustomRoleOnTenantAdminRefused(t *testing.T) {
	perms := []permission.Permission{
		permission.UsersReadTenant, permission.UsersWriteTenant,
		permission.RolesReadTenant, permission.RolesWriteTenant,
	}
	newMW := func(sink *mockAuditLogger) *AuthMiddleware {
		return newTestMiddleware(rbac.New(&certAuthzRoles{perms: perms}), withOperatorTrails(sink),
			WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
	}
	for _, perm := range perms {
		sink := &mockAuditLogger{}
		ctx := as(authtest.AdminIdentity("globex", "globex-admin"))
		_, err := newMW(sink).AuthorizeOperatorIdentityAccess(ctx, "acme", perm)
		var denied *rbac.PermissionDeniedError
		if !errors.As(err, &denied) {
			t.Fatalf("globex admin holding %s through a custom role = %v, want *rbac.PermissionDeniedError", perm, err)
		}
		wantPlatformTrailOnly(t, sink, "globex", "acme")

		sink = &mockAuditLogger{}
		if _, err := newMW(sink).AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", perm); err != nil {
			t.Fatalf("system operator holding %s through the same role = %v, want admitted", perm, err)
		}
		wantBothTrails(t, sink, "acme", audit.ResultSuccess)
	}
}

func TestOperatorIdentityAccess_OwnTenantIsNotOperatorAccess(t *testing.T) {
	sink := &mockAuditLogger{}
	m := builtInMiddleware(t, withOperatorTrails(sink))
	in := as(authtest.AdminIdentity("acme", "acme-admin"))
	for _, target := range []string{"", "acme"} {
		ctx, err := m.AuthorizeOperatorIdentityAccess(in, target, permission.UsersReadTenant)
		if err != nil || ctx != in {
			t.Fatalf("own tenant %q = (%v, %v), want the context unchanged", target, ctx, err)
		}
	}
	if len(sink.entries) != 0 {
		t.Fatalf("own-tenant access wrote %d records, want 0", len(sink.entries))
	}
}

func TestOperatorIdentityAccess_UnrecordedAccessRefused(t *testing.T) {
	sink := &mockAuditLogger{err: errors.New("tenant trail unavailable")}
	m := builtInMiddleware(t, withOperatorTrails(sink), WithAuditFailurePolicy(audit.FailOpen),
		WithIsolationPolicyReader(policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyInherit)))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersReadTenant)
	var unaudited *OperatorAccessUnauditedError
	if !errors.As(err, &unaudited) {
		t.Fatalf("unrecordable access under fail-open = %v, want *OperatorAccessUnauditedError", err)
	}
}

func TestOperatorIdentityAccess_NoPolicyReaderRefuses(t *testing.T) {
	sink := &mockAuditLogger{}
	m := builtInMiddleware(t, withOperatorTrails(sink))
	_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersReadTenant)
	var unresolved *OperatorAccessUnresolvedError
	if !errors.As(err, &unresolved) {
		t.Fatalf("access without a policy reader = %v, want *OperatorAccessUnresolvedError", err)
	}
}

// TestOperatorIdentityAccess_PolicyReadFailureIsUnavailable: a store failure
// on the tenant-policy read or on the floor read fails closed with
// *OperatorAccessUnresolvedError, classified Unavailable so a client retries
// the outage instead of reading it as a refusal.
func TestOperatorIdentityAccess_PolicyReadFailureIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(*fakeIsolationPolicy)
	}{
		{"tenant policy read", func(f *fakeIsolationPolicy) { f.getErr = errors.New("store down") }},
		{"floor read", func(f *fakeIsolationPolicy) { f.floorErr = errors.New("store down") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := policyFixture(tenant.ClusterIsolationPolicyOperatorAccess, tenant.TenantIsolationPolicyStrict)
			tc.fail(policy)
			m := builtInMiddleware(t, withOperatorTrails(&mockAuditLogger{}), WithIsolationPolicyReader(policy))
			_, err := m.AuthorizeOperatorIdentityAccess(operatorCtx(), "acme", permission.UsersReadTenant)
			var unresolved *OperatorAccessUnresolvedError
			if !errors.As(err, &unresolved) || unresolved.TenantID != "acme" {
				t.Fatalf("access with a failing %s = %v, want *OperatorAccessUnresolvedError for acme", tc.name, err)
			}
			if got := ClassifyAuthError(err); got != AuthFailureUnavailable {
				t.Fatalf("unresolved access classified %v, want unavailable", got)
			}
		})
	}
}

// TestAuthorizeOperatorIdentityAccess_NilAuthorizerBindsTarget pins the
// auth-disabled contract: a node run with authentication disabled has no
// middleware and applies none of the tenant decisions on any transport
// (docs/multi-tenancy/api.md), so a qualifier binds the named tenant and no
// qualifier keeps the caller's own.
func TestAuthorizeOperatorIdentityAccess_NilAuthorizerBindsTarget(t *testing.T) {
	var m *AuthMiddleware
	in := tenant.WithTenantID(context.Background(), "globex")

	for target, want := range map[string]string{"": "globex", "globex": "globex", "acme": "acme"} {
		ctx, err := m.AuthorizeOperatorIdentityAccess(in, target, permission.UsersReadTenant)
		if err != nil || tenant.FromContext(ctx) != want {
			t.Fatalf("nil authorizer, target %q = %v (tenant %q); want tenant %q", target, err, tenant.FromContext(ctx), want)
		}
	}
}
