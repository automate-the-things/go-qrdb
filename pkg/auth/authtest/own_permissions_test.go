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

package authtest

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestTenantRoutedRoles_RoutesByTheContextTenantAndRecordsIt(t *testing.T) {
	roles := NewTenantRoutedRoles(t, BindingTenant, OtherTenant)
	ids := []string{role.SystemRoleID(OtherTenant, role.RoleNameAuditor)}

	perms, err := roles.ResolvePermissions(tenant.WithTenantID(context.Background(), OtherTenant), ids)
	if err != nil {
		t.Fatalf("ResolvePermissions in %s: %v", OtherTenant, err)
	}
	if len(perms) == 0 {
		t.Fatal("the auditor role resolved to no permissions")
	}
	// The same role ID is not a role of BindingTenant's store.
	if _, err := roles.ResolvePermissions(tenant.WithTenantID(context.Background(), BindingTenant), ids); err == nil {
		t.Fatalf("%s's role resolved in %s", OtherTenant, BindingTenant)
	}
	if got, want := roles.Resolved(), []string{OtherTenant, BindingTenant}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Resolved() = %v, want %v", got, want)
	}
}

func TestTenantRoutedRoles_UnknownTenantIsNotFound(t *testing.T) {
	roles := NewTenantRoutedRoles(t, BindingTenant)

	if _, err := roles.Resolve(context.Background(), OtherTenant); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("Resolve(%s) error = %v, want tenant.ErrTenantNotFound", OtherTenant, err)
	}
	if got := roles.Resolved(); !reflect.DeepEqual(got, []string{OtherTenant}) {
		t.Fatalf("Resolved() = %v, want [%s]", got, OtherTenant)
	}
}
