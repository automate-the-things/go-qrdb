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

package tenant

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func identityCtx(tenantID string) context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{Subject: "u", TenantID: tenantID})
}

func TestCallerTenant(t *testing.T) {
	tests := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"identity", identityCtx("acme"), "acme"},
		{"identity wins over a bound tenant", WithTenantID(identityCtx("acme"), "globex"), "acme"},
		{"identity with no tenant is the system tenant", identityCtx(""), tenantid.System},
		{"bound tenant without identity", WithTenantID(context.Background(), "globex"), "globex"},
		{"nothing bound is the system tenant", context.Background(), tenantid.System},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := CallerTenant(tc.ctx); got != tc.want {
				t.Errorf("CallerTenant = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestConfine(t *testing.T) {
	tests := []struct {
		name      string
		ctx       context.Context
		requested string
		want      string
		denied    bool
	}{
		{"empty is the caller's own", identityCtx("acme"), "", "acme", false},
		{"own tenant", identityCtx("acme"), "acme", "acme", false},
		{"another tenant", identityCtx("acme"), "globex", "", true},
		{"the system tenant from a tenant", identityCtx("acme"), tenantid.System, "", true},
		{"system to itself", identityCtx(tenantid.System), tenantid.System, tenantid.System, false},
		{"system to another tenant: no lift", identityCtx(tenantid.System), "acme", "", true},
		{"no tenant binding names the system tenant", context.Background(), tenantid.System, tenantid.System, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Confine(tc.ctx, tc.requested, "test op")
			if tc.denied {
				var denied *CrossTenantDeniedError
				if !errors.As(err, &denied) {
					t.Fatalf("err = %v; want *CrossTenantDeniedError", err)
				}
				if denied.RequestedTenantID != tc.requested || denied.Op != "test op" {
					t.Errorf("error = %+v; want it to name the requested tenant and the op", denied)
				}
				return
			}
			if err != nil {
				t.Fatalf("Confine: %v", err)
			}
			if got != tc.want {
				t.Errorf("Confine = %q, want %q", got, tc.want)
			}
		})
	}
}

// A service principal acting in another tenant was authorized there, not at
// home, so an operation confined to the caller's own tenant is not its to
// make: neither on its own tenant nor on the one it acts in.
func TestConfine_ServicePrincipalInAnotherTenant(t *testing.T) {
	service := auth.WithIdentity(context.Background(), auth.NewServicePrincipal("billing", "globex", nil))
	for _, requested := range []string{"", "globex", "acme"} {
		_, err := Confine(WithTenantID(service, "acme"), requested, "test op")
		var denied *CrossTenantDeniedError
		if !errors.As(err, &denied) || denied.IdentityTenantID != "globex" || denied.RequestedTenantID != "acme" {
			t.Errorf("Confine(%q) = %v, want *CrossTenantDeniedError naming globex and acme", requested, err)
		}
	}
	if _, err := ConfineAuditFilter(WithTenantID(service, "acme"), audit.Filter{}); err == nil {
		t.Error("ConfineAuditFilter admitted a service principal of another tenant")
	}
	if got, err := Confine(WithTenantID(service, "globex"), "", "test op"); err != nil || got != "globex" {
		t.Errorf("Confine at home = %q, %v, want globex", got, err)
	}
}

func TestConfineAuditFilter(t *testing.T) {
	from := time.Unix(100, 0).UTC()
	in := audit.Filter{From: from, Actor: "a", Resource: "r", Action: "x", Outcome: "success", Limit: 5, Cursor: "c"}

	got, err := ConfineAuditFilter(identityCtx("acme"), in)
	if err != nil {
		t.Fatalf("ConfineAuditFilter: %v", err)
	}
	want := in
	want.TenantID = "acme"
	if got != want {
		t.Errorf("filter = %+v, want %+v (the other fields only narrow, and pass through)", got, want)
	}

	sys, err := ConfineAuditFilter(identityCtx(tenantid.System), audit.Filter{})
	if err != nil {
		t.Fatalf("ConfineAuditFilter(system): %v", err)
	}
	if sys.TenantID != tenantid.System || !sys.Untenanted {
		t.Errorf("system filter = %+v; want the system tenant plus untenanted platform events", sys)
	}

	// A request cannot set Untenanted for a tenant caller: it is recomputed.
	widened, err := ConfineAuditFilter(identityCtx("acme"), audit.Filter{Untenanted: true})
	if err != nil {
		t.Fatalf("ConfineAuditFilter: %v", err)
	}
	if widened.Untenanted {
		t.Error("a tenant caller's filter kept Untenanted, which would add platform events")
	}

	for _, foreign := range []string{"globex", tenantid.System} {
		_, err := ConfineAuditFilter(identityCtx("acme"), audit.Filter{TenantID: foreign})
		var denied *CrossTenantDeniedError
		if !errors.As(err, &denied) {
			t.Errorf("filter naming %s: err = %v; want *CrossTenantDeniedError", foreign, err)
		}
	}
	_, err = ConfineAuditFilter(identityCtx(tenantid.System), audit.Filter{TenantID: "acme"})
	var denied *CrossTenantDeniedError
	if !errors.As(err, &denied) {
		t.Errorf("system filter naming acme: err = %v; want *CrossTenantDeniedError", err)
	}
}
