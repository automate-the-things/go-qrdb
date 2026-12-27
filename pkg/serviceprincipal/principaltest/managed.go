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

package principaltest

import (
	"context"
	"reflect"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ManagedVerbs are the verbs of one transport that make a managed principal
// and write its roles, and how that transport reports a refusal.
type ManagedVerbs struct {
	Create func(ctx context.Context, req *serviceprincipal.CreateRequest) (*serviceprincipal.ServicePrincipal, error)
	Bind   func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error)
	Unbind func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error)

	Denied   func(error) bool
	NotFound func(error) bool
	Invalid  func(error) bool
}

// As returns a context of the account userID of tenantID.
func As(tenantID string, userID uint64) context.Context {
	return auth.WithIdentity(tenant.WithTenantID(context.Background(), tenantID), &auth.Identity{UserID: userID, Username: "ops", TenantID: tenantID})
}

// CheckManaged runs the contract of a managed principal over v: only its
// creator writes its roles, whatever tenant or name another caller has, and a
// principal that is not managed is written by any caller of its tenant.
// roleID is a role of tenantID; other is a second tenant.
func CheckManaged(t *testing.T, v ManagedVerbs, tenantID, other, roleID string) {
	t.Helper()
	const missing = "00000000-0000-4000-8000-000000000000"
	creator, admin, foreign := As(tenantID, 7), As(tenantID, 8), As(other, 7)
	accept := func(name string, got *serviceprincipal.ServicePrincipal, err error, is func(*serviceprincipal.ServicePrincipal) bool) {
		t.Helper()
		if err != nil || !is(got) {
			t.Fatalf("%s = %+v, %v", name, got, err)
		}
	}
	holds := func(roles ...string) func(*serviceprincipal.ServicePrincipal) bool {
		return func(p *serviceprincipal.ServicePrincipal) bool { return slices.Equal(p.RoleIDs, roles) }
	}
	want := &serviceprincipal.Management{
		Creator:    serviceprincipal.Creator{Kind: serviceprincipal.CreatorUser, TenantID: tenantID, ID: "7"},
		Transports: []string{"grpc", "rest"},
	}
	p, err := v.Create(creator, &serviceprincipal.CreateRequest{Name: "managed", Managed: true, Transports: []string{"rest", "grpc"}})
	accept("create managed", p, err, func(p *serviceprincipal.ServicePrincipal) bool { return reflect.DeepEqual(p.Management, want) })
	refuse := func(name string, is func(error) bool, err error) {
		t.Helper()
		if err == nil || !is(err) {
			t.Errorf("%s: %v, want it refused", name, err)
		}
	}
	bind := func(ctx context.Context, role string) error { _, err := v.Bind(ctx, p.ID, role); return err }
	unbind := func(ctx context.Context, role string) error { _, err := v.Unbind(ctx, p.ID, role); return err }

	refuse("bind by another account", v.Denied, bind(admin, roleID))
	refuse("bind by the creator's number in another tenant", v.NotFound, bind(foreign, roleID))
	refuse("bind of a role that is none", v.Invalid, bind(creator, missing))
	refuse("bind of a malformed role", v.Invalid, bind(creator, "admin"))
	bound, err := v.Bind(creator, p.ID, roleID)
	accept("bind by the creator", bound, err, holds(roleID))
	refuse("unbind by another account", v.Denied, unbind(admin, roleID))
	refuse("unbind by the creator's number in another tenant", v.NotFound, unbind(foreign, roleID))
	left, err := v.Unbind(creator, p.ID, roleID)
	accept("unbind by the creator", left, err, holds())
	refuse("unbind of a role not held", v.NotFound, unbind(creator, roleID))

	create := func(ctx context.Context, req *serviceprincipal.CreateRequest) error {
		_, err := v.Create(ctx, req)
		return err
	}
	refuse("create on an unknown transport", v.Invalid, create(creator, &serviceprincipal.CreateRequest{Name: "x", Managed: true, Transports: []string{"smtp"}}))
	refuse("create with transports and no manager", v.Invalid, create(creator, &serviceprincipal.CreateRequest{Name: "x", Transports: []string{"grpc"}}))
	refuse("create managed by nobody", v.Denied, create(tenant.WithTenantID(context.Background(), tenantID), &serviceprincipal.CreateRequest{Name: "x", Managed: true}))

	plain, err := v.Create(creator, &serviceprincipal.CreateRequest{Name: "plain"})
	accept("create not managed", plain, err, func(p *serviceprincipal.ServicePrincipal) bool { return p.Management == nil })
	got, err := v.Bind(admin, plain.ID, roleID)
	accept("bind by another account on a principal that is not managed", got, err, holds(roleID))
}
