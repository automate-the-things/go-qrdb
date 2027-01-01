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

package reservedperm_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/reservedperm"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	probe  permission.Permission = "check_reserved_probe:act"
	beside permission.Permission = "check_reserved_probe:read"
	holder                       = "check-probe-service"
)

func init() { permission.ReserveFor(holder, probe) }

func TestCheck(t *testing.T) {
	perms := []string{probe.String(), beside.String()}
	principal := func(edit func(*auth.Identity)) *auth.Identity {
		id := auth.NewServicePrincipal(holder, tenantid.System, perms)
		edit(id)
		return id
	}
	// A delegation never names the system tenant; one that did is still not
	// the principal.
	delegated := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: holder, Scope: perms}).Identity(t)
	delegated.ScopePermissions = perms
	delegated.TenantID = tenantid.System

	for name, tc := range map[string]struct {
		id       *auth.Identity
		p        permission.Permission
		reserved bool
		isHolder bool
	}{
		"the holder":                      {principal(func(*auth.Identity) {}), probe, true, true},
		"the holder, not a reserved one":  {principal(func(*auth.Identity) {}), beside, false, false},
		"no identity":                     {nil, probe, true, false},
		"no identity, not a reserved one": {nil, beside, false, false},
		"another name":                    {auth.NewServicePrincipal("other", tenantid.System, perms), probe, true, false},
		"a tenant":                        {principal(func(id *auth.Identity) { id.TenantID = "acme" }), probe, true, false},
		"no tenant":                       {principal(func(id *auth.Identity) { id.TenantID = "" }), probe, true, false},
		"another subject":                 {principal(func(id *auth.Identity) { id.Subject = holder }), probe, true, false},
		"no mark":                         {principal(func(id *auth.Identity) { id.Metadata = nil }), probe, true, false},
		"a tenant service ceremony":       {auth.NewTenantServiceCeremony(holder, tenantid.System, perms), probe, true, false},
		"a delegation":                    {delegated, probe, true, false},
	} {
		if reserved, isHolder := reservedperm.Check(tc.id, tc.p); reserved != tc.reserved || isHolder != tc.isHolder {
			t.Errorf("%s: Check = %v, %v, want %v, %v", name, reserved, isHolder, tc.reserved, tc.isHolder)
		}
	}
}
