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

package node_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// TestBuiltInRoleSeeder_HostReconcilesWithoutIdentity proves the host that
// built a node converges a provisioned tenant's built-in roles with no
// identity on its context: every built-in is present afterwards and the
// call is idempotent.
func TestBuiltInRoleSeeder_HostReconcilesWithoutIdentity(t *testing.T) {
	n, _, _ := newDelegatingNodeWithTrail(t, uniquePrincipal("role-seeder"))
	seeder := n.BuiltInRoleSeeder()

	if _, err := seeder.ReconcileBuiltInRoles(context.Background(), delegatingTenant); err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}
	again, err := seeder.ReconcileBuiltInRoles(context.Background(), delegatingTenant)
	if err != nil {
		t.Fatalf("second ReconcileBuiltInRoles: %v", err)
	}
	if len(again.Roles) != 0 {
		t.Errorf("second reconcile changed %d roles, want none", len(again.Roles))
	}

	resp, err := n.Services().Role.ListRoles(tenant.WithTenantID(context.Background(), delegatingTenant),
		&role.ListRolesRequest{TenantID: delegatingTenant, PageSize: 1000})
	if err != nil {
		t.Fatalf("ListRoles: %v", err)
	}
	have := make(map[string]bool, len(resp.Roles))
	for _, r := range resp.Roles {
		have[r.Name] = true
	}
	for _, b := range role.BuiltInRoles(delegatingTenant) {
		if !have[b.Name] {
			t.Errorf("built-in role %q missing after reconcile", b.Name)
		}
	}
}

// TestBuiltInRoleSeeder_RefusesEmptyTenantAndNilNode proves the refusals
// are typed.
func TestBuiltInRoleSeeder_RefusesEmptyTenantAndNilNode(t *testing.T) {
	n, _, _ := newDelegatingNodeWithTrail(t, uniquePrincipal("role-seeder-refuse"))
	var refused *lifecycle.HostRoleSeederError
	if _, err := n.BuiltInRoleSeeder().ReconcileBuiltInRoles(context.Background(), ""); !errors.As(err, &refused) {
		t.Errorf("empty tenant = %v (%T), want *lifecycle.HostRoleSeederError", err, err)
	}
	var none *node.Node
	if _, err := none.BuiltInRoleSeeder().ReconcileBuiltInRoles(context.Background(), delegatingTenant); !errors.As(err, &refused) {
		t.Errorf("nil node = %v (%T), want *lifecycle.HostRoleSeederError", err, err)
	}
}
