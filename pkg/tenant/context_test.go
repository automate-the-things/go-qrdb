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

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestEffectiveTenant(t *testing.T) {
	tests := []struct {
		name       string
		identity   string
		requested  string
		want       string
		wantDenied bool
	}{
		{"system caller empty request defaults to system", tenantid.System, "", tenantid.System, false},
		{"system caller cross-tenant request denied (no system lift)", tenantid.System, "b", "", true},
		{"system caller matching request resolves to identity", tenantid.System, tenantid.System, tenantid.System, false},
		{"tenant caller empty request resolves to identity", "a", "", "a", false},
		{"tenant caller matching request resolves to identity", "a", "a", "a", false},
		{"tenant caller cross-tenant request denied", "a", "b", "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithTenantID(context.Background(), tc.identity)
			got, err := EffectiveTenant(ctx, tc.requested, "op")
			if tc.wantDenied {
				var xt *CrossTenantDeniedError
				if !errors.As(err, &xt) {
					t.Fatalf("EffectiveTenant = (%q, %v), want CrossTenantDeniedError", got, err)
				}
				if xt.IdentityTenantID != tc.identity || xt.RequestedTenantID != tc.requested {
					t.Fatalf("error tenants = (%q,%q), want (%q,%q)",
						xt.IdentityTenantID, xt.RequestedTenantID, tc.identity, tc.requested)
				}
				return
			}
			if err != nil {
				t.Fatalf("EffectiveTenant unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("EffectiveTenant = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestOwnTenant(t *testing.T) {
	tests := []struct {
		name       string
		identity   string
		requested  string
		want       string
		wantDenied bool
	}{
		{"system caller empty request resolves to system", tenantid.System, "", tenantid.System, false},
		{"system caller cross-tenant request denied, unlike EffectiveTenant", tenantid.System, "b", "", true},
		{"system caller matching request resolves to system", tenantid.System, tenantid.System, tenantid.System, false},
		{"tenant caller empty request resolves to identity", "a", "", "a", false},
		{"tenant caller matching request resolves to identity", "a", "a", "a", false},
		{"tenant caller cross-tenant request denied", "a", "b", "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithTenantID(context.Background(), tc.identity)
			got, err := OwnTenant(ctx, tc.requested, "op")
			if tc.wantDenied {
				var xt *CrossTenantDeniedError
				if !errors.As(err, &xt) {
					t.Fatalf("OwnTenant = (%q, %v), want CrossTenantDeniedError", got, err)
				}
				if xt.IdentityTenantID != tc.identity || xt.RequestedTenantID != tc.requested {
					t.Fatalf("error tenants = (%q,%q), want (%q,%q)",
						xt.IdentityTenantID, xt.RequestedTenantID, tc.identity, tc.requested)
				}
				return
			}
			if err != nil {
				t.Fatalf("OwnTenant unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("OwnTenant = %q, want %q", got, tc.want)
			}
		})
	}
}
