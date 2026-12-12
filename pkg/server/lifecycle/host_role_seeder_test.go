package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantRoleStore opens tenantID's role store over shared exactly as the
// seeder and the first-boot adapter do, for reading back what they wrote.
func tenantRoleStore(t *testing.T, shared kvstore.KVStore, tenantID string) role.RoleServicer {
	t.Helper()
	ns, err := kvstore.NewNamespacedKVStore(shared, tenant.IdentityNamespace(tenantID))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	idx, err := tenant.NewIdentityIndex(ns)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	store, err := role.NewStore(ns, role.WithIdentityIndex(idx), role.WithAtomicIdentity())
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	return store
}

func roleNames(t *testing.T, store role.RoleServicer, tenantID string) map[string]bool {
	t.Helper()
	resp, err := store.ListRoles(context.Background(), &role.ListRolesRequest{TenantID: tenantID, PageSize: 1000})
	if err != nil {
		t.Fatalf("ListRoles: %v", err)
	}
	names := make(map[string]bool, len(resp.Roles))
	for _, r := range resp.Roles {
		names[r.Name] = true
	}
	return names
}

// TestBuiltInRoleSeeder_SeedsFreshTenantWithoutIdentity proves a host that
// carries no identity and holds no permission seeds every built-in role of
// a fresh tenant, a second call writes nothing, and each change is audited
// under the fixed host principal.
func TestBuiltInRoleSeeder_SeedsFreshTenantWithoutIdentity(t *testing.T) {
	shared := newGuardedMemKVStore()
	ring := audit.NewRingBuffer(1024)
	n := &Node{hostRoleSeeder: &BuiltInRoleSeeder{shared: shared, audit: ring}}

	report, err := n.BuiltInRoleSeeder().ReconcileBuiltInRoles(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}
	builtIns := role.BuiltInRoles("acme")
	if len(report.Roles) != len(builtIns) {
		t.Fatalf("first reconcile changed %d roles, want every built-in (%d)", len(report.Roles), len(builtIns))
	}
	names := roleNames(t, tenantRoleStore(t, shared, "acme"), "acme")
	for _, b := range builtIns {
		if !names[b.Name] {
			t.Errorf("built-in role %q not seeded", b.Name)
		}
	}

	events := ring.Snapshot()
	if len(events) == 0 {
		t.Fatal("seeding recorded no audit event")
	}
	for _, ev := range events {
		if ev.Actor != HostRoleSeederPrincipal {
			t.Errorf("audit actor = %q, want %q", ev.Actor, HostRoleSeederPrincipal)
		}
		if ev.TenantID != "acme" {
			t.Errorf("audit tenant = %q, want acme", ev.TenantID)
		}
	}

	again, err := n.BuiltInRoleSeeder().ReconcileBuiltInRoles(context.Background(), "acme")
	if err != nil {
		t.Fatalf("second ReconcileBuiltInRoles: %v", err)
	}
	if len(again.Roles) != 0 {
		t.Errorf("second reconcile changed %d roles, want none", len(again.Roles))
	}
	if got := len(ring.Snapshot()); got != len(events) {
		t.Errorf("second reconcile audited %d more events, want none", got-len(events))
	}
}

// TestBuiltInRoleSeeder_CustomRoleSurvives proves a role that is not a
// built-in is left untouched by the host's reconcile.
func TestBuiltInRoleSeeder_CustomRoleSurvives(t *testing.T) {
	shared := newGuardedMemKVStore()
	store := tenantRoleStore(t, shared, "acme")
	custom, err := store.CreateRole(context.Background(), &role.CreateRoleRequest{
		Name:        "acme-ops",
		TenantID:    "acme",
		Permissions: []permission.Permission{permission.RolesCreate},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}

	seeder := &BuiltInRoleSeeder{shared: shared}
	if _, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme"); err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}

	resp, err := store.ListRoles(context.Background(), &role.ListRolesRequest{TenantID: "acme", PageSize: 1000})
	if err != nil {
		t.Fatalf("ListRoles: %v", err)
	}
	var found *role.Role
	for _, r := range resp.Roles {
		if r.Name == custom.Name {
			found = r
		}
	}
	if found == nil {
		t.Fatal("custom role removed by reconcile")
	}
	if len(found.Permissions) != 1 || found.Permissions[0] != permission.RolesCreate {
		t.Errorf("custom role permissions = %v, want [%s]", found.Permissions, permission.RolesCreate)
	}
	if !found.UpdatedAt.Equal(custom.UpdatedAt) {
		t.Errorf("custom role UpdatedAt changed: %v -> %v", custom.UpdatedAt, found.UpdatedAt)
	}
}

// TestBuiltInRoleSeeder_Refusals proves the seeder refuses, with a typed
// error, an empty or invalid tenant id and a node not yet composed.
func TestBuiltInRoleSeeder_Refusals(t *testing.T) {
	composed := &Node{hostRoleSeeder: &BuiltInRoleSeeder{shared: newGuardedMemKVStore()}}
	cases := []struct {
		name     string
		node     *Node
		tenantID string
	}{
		{"empty tenant", composed, ""},
		{"invalid tenant", composed, "not a tenant/id"},
		{"node not composed", &Node{}, "acme"},
		{"nil node", nil, "acme"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.node.BuiltInRoleSeeder().ReconcileBuiltInRoles(context.Background(), tc.tenantID)
			var refused *HostRoleSeederError
			if !errors.As(err, &refused) {
				t.Fatalf("ReconcileBuiltInRoles = %v (%T), want *HostRoleSeederError", err, err)
			}
		})
	}
}
