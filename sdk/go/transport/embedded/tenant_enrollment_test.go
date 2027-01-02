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

package embedded

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollmenttest"
)

func TestTenantEnrollment(t *testing.T) {
	enrollmenttest.Run(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service) enrollmenttest.Client {
		t.Helper()
		return newExtTransport(t, WithTenantService(tenants), WithTenantEnrollment(svc))
	})
}

func TestTenantEnrollment_ErrorTypes(t *testing.T) {
	tenants := authtest.NewTenants(t, tenantid.System, "acme", "globex")
	tr := newExtTransport(t, WithTenantService(tenants), WithTenantEnrollment(servicetest.NewTenantEnrollment(t, tenants, nil, "globex")))
	required := false
	var contended *enrollpolicy.EnrollmentContendedError
	if _, err := tr.SetTenantEnrollment(t.Context(), &transport.SetTenantEnrollmentRequest{TenantID: "globex", EKRequired: &required}); !errors.As(err, &contended) {
		t.Errorf("a set that keeps losing = %v, want an *enrollpolicy.EnrollmentContendedError", err)
	}
	if _, err := tr.SetTenantEnrollment(t.Context(), &transport.SetTenantEnrollmentRequest{TenantID: "acme"}); !errors.Is(err, enrollpolicy.ErrNoSetting) {
		t.Errorf("a set that names no setting = %v, want enrollpolicy.ErrNoSetting", err)
	}
	bare := newExtTransport(t, WithTenantService(tenants))
	var none *NilServiceError
	if _, err := bare.GetTenantEnrollment(t.Context(), "acme"); !errors.As(err, &none) {
		t.Errorf("get without the service = %v, want a *NilServiceError", err)
	}
}

// TestTenantEnrollment_Authorization drives the settings as acme's Admin, as
// an account without a role, and as the system tenant's Admin.
func TestTenantEnrollment_Authorization(t *testing.T) {
	tenants := authtest.NewTenants(t, tenantid.System, "acme", "globex", "strict")
	tenants.MakeStrict(t, "strict")
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme", "globex", "strict")
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithIsolationPolicyReader(tenants))
	tr := newExtTransport(t, WithTenantService(tenants), WithAuthMiddleware(mw),
		WithTenantEnrollment(servicetest.NewTenantEnrollment(t, tenants, nil)))

	admin := authtest.AdminIdentity("acme", "acme-admin")
	nobody := &auth.Identity{Subject: "nobody", TenantID: "acme"}
	operator := authtest.AdminIdentity(tenantid.System, "root")
	set := func(id *auth.Identity, tenantID string) error {
		required := false
		_, err := tr.SetTenantEnrollment(ctxFor(id), &transport.SetTenantEnrollmentRequest{TenantID: tenantID, EKRequired: &required})
		return err
	}
	get := func(id *auth.Identity, tenantID string) error {
		_, err := tr.GetTenantEnrollment(ctxFor(id), tenantID)
		return err
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"acme's Admin sets globex", set(admin, "globex")},
		{"acme's Admin reads globex", get(admin, "globex")},
		{"an account without a role sets acme", set(nobody, "acme")},
		{"an account without a role reads acme", get(nobody, "acme")},
	} {
		if !errors.Is(tc.err, auth.ErrUnauthorized) {
			t.Errorf("%s = %v, want auth.ErrUnauthorized", tc.name, tc.err)
		}
	}
	enabled := true
	if _, err := tr.SetTenantEnrollment(ctxFor(nobody), &transport.SetTenantEnrollmentRequest{TenantID: "acme", EndorsementEnabled: &enabled}); !errors.Is(err, auth.ErrUnauthorized) {
		t.Errorf("an account without a role opts acme in = %v, want auth.ErrUnauthorized", err)
	}
	for name, err := range map[string]error{"sets": set(operator, "strict"), "reads": get(operator, "strict")} {
		var isolated *authmw.CrossTenantIsolationError
		if !errors.As(err, &isolated) {
			t.Errorf("the operator %s a strict tenant = %v, want an *authmw.CrossTenantIsolationError", name, err)
		}
	}
	for id, reader := range map[string]*auth.Identity{"acme": operator, "globex": operator, "strict": authtest.AdminIdentity("strict", "strict-admin")} {
		if got, err := tr.GetTenantEnrollment(ctxFor(reader), id); err != nil || got.EKRequiredSet || got.EndorsementEnabledSet {
			t.Fatalf("after the refusals %s = %+v, %v; want nothing stored", id, got, err)
		}
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"acme's Admin sets acme", set(admin, "acme")},
		{"acme's Admin reads acme", get(admin, "acme")},
		{"the operator sets globex", set(operator, "globex")},
	} {
		if tc.err != nil {
			t.Errorf("%s: %v", tc.name, tc.err)
		}
	}
}
