package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// stubTenants is a tenantLookup that knows exactly the tenants it names;
// any other tenant is reported as tenant.GetTenant reports an absent
// record, wrapping tenant.ErrTenantNotFound.
type stubTenants map[string]bool

func (s stubTenants) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if !s[tenantID] {
		return nil, fmt.Errorf("tenant %q: %w", tenantID, tenant.ErrTenantNotFound)
	}
	return &tenant.TenantInfo{ID: tenantID}, nil
}

// failingTenants is a tenantLookup whose every lookup fails with err.
type failingTenants struct{ err error }

func (f failingTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, f.err
}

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
	n := &Node{hostRoleSeeder: &BuiltInRoleSeeder{shared: shared, audit: ring, tenants: stubTenants{"acme": true}}}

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

	seeder := &BuiltInRoleSeeder{shared: shared, tenants: stubTenants{"acme": true}}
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
// error naming the tenant, an empty or invalid tenant id, a tenant that
// does not exist (#2292), a seeder with no tenant service bound and a node
// not yet composed, and writes no role under the refused tenant.
func TestBuiltInRoleSeeder_Refusals(t *testing.T) {
	shared := newGuardedMemKVStore()
	composed := &Node{hostRoleSeeder: &BuiltInRoleSeeder{shared: shared, tenants: stubTenants{"acme": true}}}
	cases := []struct {
		name     string
		node     *Node
		tenantID string
	}{
		{"empty tenant", composed, ""},
		{"invalid tenant", composed, "not a tenant/id"},
		{"unknown tenant", composed, "ghost"},
		{"no tenant service bound", &Node{hostRoleSeeder: &BuiltInRoleSeeder{shared: shared}}, "acme"},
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
			if refused.TenantID != tc.tenantID {
				t.Errorf("refusal names tenant %q, want %q", refused.TenantID, tc.tenantID)
			}
		})
	}
	for _, id := range []string{"ghost", "acme"} {
		if names := roleNames(t, tenantRoleStore(t, shared, id), id); len(names) != 0 {
			t.Errorf("refused reconcile wrote roles under %s: %v", id, names)
		}
	}
}

// TestBuiltInRoleSeeder_LookupErrorPassesThrough proves a tenant lookup
// failure other than not-found is returned unchanged, not reported as an
// absent tenant, and nothing is seeded.
func TestBuiltInRoleSeeder_LookupErrorPassesThrough(t *testing.T) {
	shared := newGuardedMemKVStore()
	boom := errors.New("tenant store unavailable")
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: failingTenants{err: boom}}
	_, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	if !errors.Is(err, boom) {
		t.Fatalf("ReconcileBuiltInRoles = %v, want the lookup error", err)
	}
	var refused *HostRoleSeederError
	if errors.As(err, &refused) {
		t.Fatalf("lookup failure reported as refusal %v", refused)
	}
	if names := roleNames(t, tenantRoleStore(t, shared, "acme"), "acme"); len(names) != 0 {
		t.Errorf("failed lookup seeded roles: %v", names)
	}
}

// TestBuiltInRoleSeeder_SystemTenantRefusedBeforeLookup proves the system
// tenant, which has no stored tenant record, is refused as a reserved id
// before any tenant lookup is made, so it is never misreported as a
// tenant that does not exist.
func TestBuiltInRoleSeeder_SystemTenantRefusedBeforeLookup(t *testing.T) {
	lookupErr := errors.New("lookup must not be called")
	seeder := &BuiltInRoleSeeder{shared: newGuardedMemKVStore(), tenants: failingTenants{err: lookupErr}}
	_, err := seeder.ReconcileBuiltInRoles(context.Background(), tenantid.System)
	var refused *HostRoleSeederError
	if !errors.As(err, &refused) {
		t.Fatalf("ReconcileBuiltInRoles(system) = %v (%T), want *HostRoleSeederError", err, err)
	}
	if refused.Reason == "tenant does not exist" {
		t.Errorf("system tenant refused as absent, want refused as a reserved id: %v", refused)
	}
}

// hookTenants is a tenantLookup that knows tenant id and runs after, if
// set, once its lookup has answered: the window in which a concurrent
// delete can land between the seeder's existence check and its writes.
type hookTenants struct {
	id      string
	refusal error
	after   func()
}

func (h hookTenants) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if tenantID != h.id {
		return nil, fmt.Errorf("tenant %q: %w", tenantID, tenant.ErrTenantNotFound)
	}
	if h.after != nil {
		h.after()
	}
	return &tenant.TenantInfo{ID: tenantID, Refusal: h.refusal}, nil
}

// identityKeys lists every key shared holds under tenantID's identity
// namespace.
func identityKeys(t *testing.T, shared kvstore.KVStore, tenantID string) []string {
	t.Helper()
	keys, err := shared.List(context.Background(), tenant.IdentityNamespace(tenantID))
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	return keys
}

// TestBuiltInRoleSeeder_TenantDeletedAfterLookupWritesNothing: a tenant
// deleted after the seeder's existence check and before its role writes
// (the delete's tombstone lands in that window) gets no role: every write is
// fenced on the tombstone, and the call answers the tenant as not existing.
func TestBuiltInRoleSeeder_TenantDeletedAfterLookupWritesNothing(t *testing.T) {
	shared := newGuardedMemKVStore()
	deleteTenant := func() {
		// tenant deletion's first durable step: the tombstone fence.
		if err := shared.Put(context.Background(), tenant.TombstonePrefix+"acme", []byte(`{"deleted_at":"now"}`)); err != nil {
			t.Fatalf("tombstone: %v", err)
		}
	}
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme", after: deleteTenant}}

	report, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	var refused *HostRoleSeederError
	if !errors.As(err, &refused) || refused.Reason != "tenant does not exist" || refused.TenantID != "acme" {
		t.Fatalf("ReconcileBuiltInRoles = %v (%T), want the tenant answered as not existing", err, err)
	}
	if report != nil {
		t.Fatalf("report = %+v, want none for a deleted tenant", report)
	}
	if keys := identityKeys(t, shared, "acme"); len(keys) != 0 {
		t.Fatalf("a deleted tenant got identity writes: %v", keys)
	}
}

// TestBuiltInRoleSeeder_FenceHoldsOnAnUnchangedTombstone: the fence is the
// tombstone's value when the call began, not its absence, so a live tenant
// whose id carries an older tombstone (a deletion undone) is still seeded.
func TestBuiltInRoleSeeder_FenceHoldsOnAnUnchangedTombstone(t *testing.T) {
	shared := newGuardedMemKVStore()
	if err := shared.Put(context.Background(), tenant.TombstonePrefix+"acme", []byte(`{"state":"undone"}`)); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme"}}
	if _, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme"); err != nil {
		t.Fatalf("ReconcileBuiltInRoles: %v", err)
	}
	names := roleNames(t, tenantRoleStore(t, shared, "acme"), "acme")
	for _, want := range []string{role.RoleNameAdmin} {
		if !names[want] {
			t.Fatalf("role %q not seeded; have %v", want, names)
		}
	}
}

// TestBuiltInRoleSeeder_RefusedTenantIsNotSeeded: a tenant this node
// refuses to serve (TenantInfo.Refusal) is answered with that refusal and
// gets no role.
func TestBuiltInRoleSeeder_RefusedTenantIsNotSeeded(t *testing.T) {
	shared := newGuardedMemKVStore()
	refusal := errors.New("pool vol-a not open on this node")
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme", refusal: refusal}}

	report, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	if !errors.Is(err, refusal) {
		t.Fatalf("ReconcileBuiltInRoles = %v, want the tenant's refusal", err)
	}
	if report != nil {
		t.Fatalf("report = %+v, want none for a refused tenant", report)
	}
	if keys := identityKeys(t, shared, "acme"); len(keys) != 0 {
		t.Fatalf("a refused tenant got identity writes: %v", keys)
	}
}

// TestBuiltInRoleSeeder_UnguardedStoreRefused: a shared store with no
// guarded batch cannot fence the writes on the tenant's deletion, so the
// seeder refuses rather than write unfenced.
func TestBuiltInRoleSeeder_UnguardedStoreRefused(t *testing.T) {
	shared := struct{ kvstore.KVStore }{newGuardedMemKVStore()}
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme"}}
	_, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	var refused *HostRoleSeederError
	if !errors.As(err, &refused) {
		t.Fatalf("ReconcileBuiltInRoles over an unguarded store = %v (%T), want *HostRoleSeederError", err, err)
	}
}
