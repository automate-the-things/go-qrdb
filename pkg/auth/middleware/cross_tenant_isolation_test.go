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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// isolationReader is a faithful IsolationPolicyReader double: the cluster
// floor and each tenant's own policy, answered exactly as stored, with an
// absent tenant answering tenant.ErrTenantNotFound as the tenant service does.
type isolationReader struct {
	floor    tenant.ClusterIsolationPolicy
	floorErr error
	tenants  map[string]tenant.TenantIsolationPolicy
	getErr   error
	gets     []string
}

func (r *isolationReader) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	if r.floorErr != nil {
		return "", r.floorErr
	}
	if r.floor == tenant.ClusterIsolationPolicyUnset {
		return tenant.ClusterIsolationPolicyOperatorAccess, nil
	}
	return r.floor, nil
}

func (r *isolationReader) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	r.gets = append(r.gets, id)
	if r.getErr != nil {
		return nil, r.getErr
	}
	policy, ok := r.tenants[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id, Status: tenant.StatusActive, IsolationPolicy: policy}, nil
}

// operatorAccess is acme and globex both inheriting an operator-access floor.
func operatorAccess() *isolationReader {
	return &isolationReader{
		floor: tenant.ClusterIsolationPolicyOperatorAccess,
		tenants: map[string]tenant.TenantIsolationPolicy{
			"acme":   tenant.TenantIsolationPolicyInherit,
			"globex": tenant.TenantIsolationPolicyInherit,
		},
	}
}

func rootCtx() context.Context {
	return as(authtest.AdminIdentity(tenantid.System, "root"))
}

func wantIsolationRefusal(t *testing.T, err error, wantPolicy tenant.ClusterIsolationPolicy, wantCause bool) {
	t.Helper()
	var iso *CrossTenantIsolationError
	if !errors.As(err, &iso) {
		t.Fatalf("err = %v, want *CrossTenantIsolationError", err)
	}
	if iso.Policy != wantPolicy {
		t.Fatalf("policy = %q, want %q", iso.Policy, wantPolicy)
	}
	if (iso.Err != nil) != wantCause {
		t.Fatalf("cause = %v, want cause present %v", iso.Err, wantCause)
	}
	var denied *tenant.CrossTenantDeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("err = %v does not unwrap to *tenant.CrossTenantDeniedError", err)
	}
	if ClassifyAuthError(err) != AuthFailureUnauthorized {
		t.Fatalf("class = %v, want an authorization failure", ClassifyAuthError(err))
	}
}

// An operator-access tenant is readable by the system admin.
func TestAuthorizeCrossTenantRead_OperatorAccessTenantAllowed(t *testing.T) {
	m := builtInMiddleware(t, WithIsolationPolicyReader(operatorAccess()))
	for _, perm := range iamReadPerms {
		got, err := m.AuthorizeCrossTenantRead(rootCtx(), "acme", perm)
		if err != nil {
			t.Fatalf("%s: refused: %v", perm, err)
		}
		if tid := tenant.FromContext(got); tid != "acme" {
			t.Fatalf("%s: context tenant = %q, want acme", perm, tid)
		}
	}
}

// A tenant strict on its own, or under a strict cluster floor, is refused.
func TestAuthorizeCrossTenantRead_StrictTenantRefused(t *testing.T) {
	ownStrict := operatorAccess()
	ownStrict.tenants["acme"] = tenant.TenantIsolationPolicyStrict
	strictFloor := operatorAccess()
	strictFloor.floor = tenant.ClusterIsolationPolicyStrict
	for name, r := range map[string]*isolationReader{"tenant strict": ownStrict, "floor strict": strictFloor} {
		t.Run(name, func(t *testing.T) {
			m := builtInMiddleware(t, WithIsolationPolicyReader(r))
			for _, perm := range iamReadPerms {
				got, err := m.AuthorizeCrossTenantRead(rootCtx(), "acme", perm)
				if got != nil {
					t.Fatalf("%s: context returned with a refusal", perm)
				}
				wantIsolationRefusal(t, err, tenant.ClusterIsolationPolicyStrict, false)
			}
		})
	}
	// The other, operator-access tenant stays readable beside a strict one.
	m := builtInMiddleware(t, WithIsolationPolicyReader(ownStrict))
	if _, err := m.AuthorizeCrossTenantRead(rootCtx(), "globex", permission.UsersList); err != nil {
		t.Fatalf("globex refused beside strict acme: %v", err)
	}
}

// Every way the policy can go unresolved refuses.
func TestAuthorizeCrossTenantRead_UnresolvablePolicyRefused(t *testing.T) {
	floorErr := operatorAccess()
	floorErr.floorErr = errors.New("floor read failed")
	getErr := operatorAccess()
	getErr.getErr = errors.New("tenant read failed")
	cases := map[string]struct {
		opts   []Option
		target string
	}{
		"no reader wired":   {nil, "acme"},
		"floor read fails":  {[]Option{WithIsolationPolicyReader(floorErr)}, "acme"},
		"tenant read fails": {[]Option{WithIsolationPolicyReader(getErr)}, "acme"},
		"no such tenant":    {[]Option{WithIsolationPolicyReader(operatorAccess())}, "initech"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			m := builtInMiddleware(t, tc.opts...)
			_, err := m.AuthorizeCrossTenantRead(rootCtx(), tc.target, permission.RolesList)
			wantIsolationRefusal(t, err, "", true)
		})
	}
}

// A case or whitespace variant of a tenant id is no tenant id: it is refused
// without reading any tenant record, never folded onto the tenant it
// resembles.
func TestAuthorizeCrossTenantRead_IDVariantsRefused(t *testing.T) {
	for _, target := range []string{"ACME", "Acme", " acme", "acme ", "acme\t", "ac/me"} {
		r := operatorAccess()
		m := builtInMiddleware(t, WithIsolationPolicyReader(r))
		_, err := m.AuthorizeCrossTenantRead(rootCtx(), target, permission.UsersRead)
		wantIsolationRefusal(t, err, "", true)
		if len(r.gets) != 0 {
			t.Fatalf("%q: read tenant records %v", target, r.gets)
		}
	}
}

// The same-tenant branch compares canonical ids: the system admin naming the
// system tenant is its own tenant, and a tenant principal's variant of its
// own id is a cross read it holds no grant for.
func TestAuthorizeCrossTenantRead_SameTenantCanonical(t *testing.T) {
	m := builtInMiddleware(t)
	ctx := rootCtx()
	got, err := m.AuthorizeCrossTenantRead(ctx, tenantid.System, permission.RolesList)
	if err != nil || got != ctx {
		t.Fatalf("system admin naming system: (%v), want ctx unchanged", err)
	}
	acme := as(authtest.AdminIdentity("acme", "acme-admin"))
	if _, err := m.AuthorizeCrossTenantRead(acme, "ACME", permission.RolesList); err == nil {
		t.Fatal("acme admin admitted under a variant of its own id")
	}
}
