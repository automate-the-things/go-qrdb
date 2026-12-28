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

package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/identityidx"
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

func (s stubTenants) GetTenantRecord(_ context.Context, tenantID string) ([]byte, *tenant.TenantInfo, error) {
	if !s[tenantID] {
		return nil, nil, fmt.Errorf("tenant %q: %w", tenantID, tenant.ErrTenantNotFound)
	}
	return recordBytes(tenantID), &tenant.TenantInfo{ID: tenantID}, nil
}

// failingTenants is a tenantLookup whose every lookup fails with err.
type failingTenants struct{ err error }

func (f failingTenants) GetTenantRecord(context.Context, string) ([]byte, *tenant.TenantInfo, error) {
	return nil, nil, f.err
}

// newLiveIdentityIndex builds an identity index over store that reads the
// tenants' tombstones from it, as the daemon's index reads them from its
// tenant service: an index without a reader refuses a deletable tenant's
// claim (Codex round 3 on #2075, finding 3).
func newLiveIdentityIndex(store kvstore.KVStore) (tenant.IdentityIndex, error) {
	live, err := tenant.NewKVTenantService(store, nil)
	if err != nil {
		return nil, err
	}
	return tenant.NewIdentityIndex(store, live)
}

// tenantRoleStore opens tenantID's role store over shared exactly as the
// seeder and the first-boot adapter do, for reading back what they wrote.
func tenantRoleStore(t *testing.T, shared kvstore.KVStore, tenantID string) role.RoleServicer {
	t.Helper()
	ns, err := kvstore.NewNamespacedKVStore(shared, tenant.IdentityNamespace(tenantID))
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	idx, err := newLiveIdentityIndex(ns)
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

// storeRecord stores a metadata record for tenantID in shared, as tenant
// creation does: the record the seeder guards its writes on.
func storeRecord(t *testing.T, shared kvstore.KVStore, tenantID string) {
	t.Helper()
	if err := shared.Put(context.Background(), tenant.MetadataKey(tenantID), recordBytes(tenantID)); err != nil {
		t.Fatalf("store tenant record: %v", err)
	}
}

// recordBytes is the record storeRecord stores for tenantID, and the bytes
// the lookup doubles answer as decoded and checked.
func recordBytes(tenantID string) []byte {
	return []byte(`{"id":"` + tenantID + `"}`)
}

// TestBuiltInRoleSeeder_SeedsFreshTenantWithoutIdentity proves a host that
// carries no identity and holds no permission seeds every built-in role of
// a fresh tenant, a second call writes nothing, and each change is audited
// under the fixed host principal.
func TestBuiltInRoleSeeder_SeedsFreshTenantWithoutIdentity(t *testing.T) {
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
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

// TestBuiltInRoleSeeder_HostFirstClaimsLandInTheSystemNamespace seeds a
// tenant through the host seeder before any other seeder runs (Codex round 3
// finding 4 on #2075): its claims and per-tenant entries must land in the
// system namespace, where the CreateTenant seeder finds them held by the same
// tenant and DeleteTenant's RemoveTenantClaims frees them.
func TestBuiltInRoleSeeder_HostFirstClaimsLandInTheSystemNamespace(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: stubTenants{"acme": true}}

	if _, err := seeder.ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatalf("host ReconcileBuiltInRoles: %v", err)
	}
	assertBuiltInRolesIndexedInSystem(t, shared, "acme")

	// The CreateTenant seeder running after the host's sees every built-in
	// claimed by acme already and converges without a conflict.
	if err := (roleSeederAdapter{shared: shared}).ReconcileBuiltInRoles(ctx, "acme"); err != nil {
		t.Fatalf("adapter ReconcileBuiltInRoles after the host seeder: %v", err)
	}
	assertBuiltInRolesIndexedInSystem(t, shared, "acme")

	system, err := kvstore.NewNamespacedKVStore(shared, "system/")
	if err != nil {
		t.Fatalf("NewNamespacedKVStore: %v", err)
	}
	index, err := newLiveIdentityIndex(system)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	releaser, ok := index.(tenant.IdentityReleaser)
	if !ok {
		t.Fatal("the identity index is not an IdentityReleaser")
	}
	if err := releaser.RemoveTenantClaims(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantClaims: %v", err)
	}
	assertNoIdentityKeysFor(t, shared, "acme")
}

// isolatedTenants reports every tenant it holds as barrier-isolated.
type isolatedTenants map[string]bool

func (s isolatedTenants) GetTenantRecord(_ context.Context, tenantID string) ([]byte, *tenant.TenantInfo, error) {
	if !s[tenantID] {
		return nil, nil, fmt.Errorf("tenant %q: %w", tenantID, tenant.ErrTenantNotFound)
	}
	return recordBytes(tenantID), &tenant.TenantInfo{ID: tenantID, IsolationType: tenant.IsolationBarrier}, nil
}

// homeResolver resolves the isolated tenant to its home store, and every
// other tenant to its namespace of the shared store.
type homeResolver struct {
	shared   kvstore.KVStore
	home     kvstore.KVStore
	isolated string
}

func (r homeResolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if tenantID == r.isolated {
		return r.home, nil
	}
	return kvstore.NewNamespacedKVStore(r.shared, tenant.IdentityNamespace(tenantID))
}

func (r homeResolver) InHome(_ context.Context, tenantID string) (bool, error) {
	return tenantID == r.isolated, nil
}

// An isolated tenant's built-ins are seeded in its home store, and nothing
// of them -- no role record, claim or per-tenant entry -- lands in the
// shared store (Codex round 4 on #2075).
func TestBuiltInRoleSeeder_IsolatedTenantSeedsItsHomeStore(t *testing.T) {
	ctx := context.Background()
	shared := newGuardedMemKVStore()
	home := newGuardedMemKVStore()
	storeRecord(t, shared, "iso")
	seeder := &BuiltInRoleSeeder{
		shared:   shared,
		tenants:  isolatedTenants{"iso": true},
		resolver: homeResolver{shared: shared, home: home, isolated: "iso"},
	}

	if _, err := seeder.ReconcileBuiltInRoles(ctx, "iso"); err != nil {
		t.Fatalf("host ReconcileBuiltInRoles: %v", err)
	}
	homeRoles, err := role.NewStore(home)
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	names := roleNames(t, homeRoles, "iso")
	for _, r := range role.BuiltInRoles("iso") {
		if !names[r.Name] {
			t.Errorf("built-in role %q is not in the home store", r.Name)
		}
	}
	if keys := seededIdentityKeys(t, shared, "system/"+identityidx.Keyspace); len(keys) != 0 {
		t.Errorf("isolated tenant's keys in the system namespace: %v", keys)
	}
	if keys := identityKeys(t, shared, "iso"); len(keys) != 0 {
		t.Errorf("isolated tenant's keys in the shared store: %v", keys)
	}

	// Without a resolver the isolated tenant is refused, never written to
	// the shared store.
	bare := &BuiltInRoleSeeder{shared: shared, tenants: isolatedTenants{"iso": true}}
	var refused *HostRoleSeederError
	if _, err := bare.ReconcileBuiltInRoles(ctx, "iso"); !errors.As(err, &refused) {
		t.Fatalf("no resolver: err = %v, want *HostRoleSeederError", err)
	}
	if keys := seededIdentityKeys(t, shared, "system/"+identityidx.Keyspace); len(keys) != 0 {
		t.Errorf("no resolver: keys in the system namespace: %v", keys)
	}
}

// swappingTenants answers an isolated tenant's record from a pointer, so a
// test can replace or remove it mid-call.
type swappingTenants struct {
	id     string
	record *[]byte
}

func (s swappingTenants) GetTenantRecord(_ context.Context, tenantID string) ([]byte, *tenant.TenantInfo, error) {
	if tenantID != s.id || *s.record == nil {
		return nil, nil, fmt.Errorf("tenant %q: %w", tenantID, tenant.ErrTenantNotFound)
	}
	return *s.record, &tenant.TenantInfo{ID: tenantID, IsolationType: tenant.IsolationBarrier}, nil
}

// resolveHookResolver is homeResolver with a hook that runs inside Resolve.
type resolveHookResolver struct {
	homeResolver
	during func()
}

func (r resolveHookResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	if r.during != nil {
		r.during()
	}
	return r.homeResolver.Resolve(ctx, tenantID)
}

// An isolated tenant whose record is replaced (its id reused after an undone
// create) or removed while its home store resolves gets no role: the home
// resolved may be the replacement's, which the seeder never judged, so the
// record is read again after Resolve and must be the one checked (Codex
// round 5 on #2075, host_role_seeder.go:328).
func TestBuiltInRoleSeeder_IsolatedRecordChangedDuringResolveWritesNothing(t *testing.T) {
	for name, next := range map[string][]byte{
		"replaced": []byte(`{"id":"iso","created_at":"later"}`),
		"removed":  nil,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			shared := newGuardedMemKVStore()
			home := newGuardedMemKVStore()
			record := recordBytes("iso")
			seeder := &BuiltInRoleSeeder{
				shared:  shared,
				tenants: swappingTenants{id: "iso", record: &record},
				resolver: resolveHookResolver{
					homeResolver: homeResolver{shared: shared, home: home, isolated: "iso"},
					during:       func() { record = next },
				},
			}

			_, err := seeder.ReconcileBuiltInRoles(ctx, "iso")
			var gone *HostRoleSeederError
			if !errors.As(err, &gone) {
				t.Fatalf("err = %v, want *HostRoleSeederError", err)
			}
			homeRoles, err := role.NewStore(home)
			if err != nil {
				t.Fatalf("role.NewStore: %v", err)
			}
			if names := roleNames(t, homeRoles, "iso"); len(names) != 0 {
				t.Fatalf("roles seeded in a home whose record changed: %v", names)
			}
		})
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

	storeRecord(t, shared, "acme")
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

// hookTenants is a tenantLookup that knows tenant id, answering record
// (recordBytes(id) when nil) as the bytes it decoded and checked, and runs
// after, if set, once its lookup has read them: the window in which a
// concurrent delete, undo or id reuse can land between the seeder's
// existence check and its writes.
type hookTenants struct {
	id      string
	record  []byte
	refusal error
	after   func()
}

func (h hookTenants) GetTenantRecord(_ context.Context, tenantID string) ([]byte, *tenant.TenantInfo, error) {
	if tenantID != h.id {
		return nil, nil, fmt.Errorf("tenant %q: %w", tenantID, tenant.ErrTenantNotFound)
	}
	record := h.record
	if record == nil {
		record = recordBytes(tenantID)
	}
	if h.after != nil {
		h.after()
	}
	return record, &tenant.TenantInfo{ID: tenantID, Refusal: h.refusal}, nil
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
	storeRecord(t, shared, "acme")
	deleteTenant := func() {
		// tenant deletion's first durable step: the tombstone fence.
		if err := shared.Put(context.Background(), tenant.TombstonePrefix+"acme", []byte(`{"deleted_at":"now"}`)); err != nil {
			t.Fatalf("tombstone: %v", err)
		}
	}
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme", after: deleteTenant}}

	start := time.Now()
	report, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	// The refusal is definite (marked not applied): the role store must not
	// poll its 5 s reconcile window for an outcome it believes unknown.
	if took := time.Since(start); took >= 2*time.Second {
		t.Fatalf("ReconcileBuiltInRoles took %v, want a definite refusal under 2s", took)
	}
	refused, ok := err.(*HostRoleSeederError)
	if !ok || refused.Reason != "tenant does not exist" || refused.TenantID != "acme" {
		t.Fatalf("ReconcileBuiltInRoles = %v (%T), want the bare refusal answering the tenant as not existing", err, err)
	}
	if report != nil {
		t.Fatalf("report = %+v, want none for a deleted tenant", report)
	}
	if keys := identityKeys(t, shared, "acme"); len(keys) != 0 {
		t.Fatalf("a deleted tenant got identity writes: %v", keys)
	}
}

// TestBuiltInRoleSeeder_RecordRemovedAfterLookupWritesNothing: a create
// undone after the seeder's lookup removes the tenant record and writes no
// tombstone; the seeder guards on the record it read, so no role is
// written and the call answers the tenant as not existing.
func TestBuiltInRoleSeeder_RecordRemovedAfterLookupWritesNothing(t *testing.T) {
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	undoCreate := func() {
		if err := shared.Delete(context.Background(), tenant.MetadataKey("acme")); err != nil {
			t.Fatalf("delete record: %v", err)
		}
	}
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme", after: undoCreate}}

	start := time.Now()
	report, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	if took := time.Since(start); took >= 2*time.Second {
		t.Fatalf("ReconcileBuiltInRoles took %v, want a definite refusal under 2s", took)
	}
	var refused *HostRoleSeederError
	if !errors.As(err, &refused) || refused.Reason != "tenant does not exist" || refused.TenantID != "acme" {
		t.Fatalf("ReconcileBuiltInRoles = %v (%T), want the tenant answered as not existing", err, err)
	}
	if report != nil {
		t.Fatalf("report = %+v, want none", report)
	}
	if keys := identityKeys(t, shared, "acme"); len(keys) != 0 {
		t.Fatalf("an undone tenant got identity writes: %v", keys)
	}
}

// TestBuiltInRoleSeeder_RecordReplacedAfterLookupWritesNothing: a create
// undone and its id reused between the seeder's lookup and its first write
// leaves a replacement record the lookup never checked (here, one for a
// volume tenant this node would refuse). The writes are guarded on the bytes
// the lookup decoded, not on a re-read, so no role is written and the call
// answers the record as changed, promptly.
func TestBuiltInRoleSeeder_RecordReplacedAfterLookupWritesNothing(t *testing.T) {
	shared := newGuardedMemKVStore()
	storeRecord(t, shared, "acme")
	replace := func() {
		ctx := context.Background()
		if err := shared.Delete(ctx, tenant.MetadataKey("acme")); err != nil {
			t.Fatalf("undo create: %v", err)
		}
		if err := shared.Put(ctx, tenant.MetadataKey("acme"), []byte(`{"id":"acme","isolation_type":"volume","volume_pool":"vol-b"}`)); err != nil {
			t.Fatalf("reuse id: %v", err)
		}
	}
	seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme", after: replace}}

	start := time.Now()
	report, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
	if took := time.Since(start); took >= 2*time.Second {
		t.Fatalf("ReconcileBuiltInRoles took %v, want a definite refusal under 2s", took)
	}
	refused, ok := err.(*HostRoleSeederError)
	if !ok || refused.Reason != "tenant record changed while its roles converged" || refused.TenantID != "acme" {
		t.Fatalf("ReconcileBuiltInRoles = %v (%T), want the record answered as changed", err, err)
	}
	if report != nil {
		t.Fatalf("report = %+v, want none", report)
	}
	if keys := identityKeys(t, shared, "acme"); len(keys) != 0 {
		t.Fatalf("a replacement tenant the lookup never checked got identity writes: %v", keys)
	}
}

// TestBuiltInRoleSeeder_ReadErrorAfterRefusalReturnsPromptly: a batch the
// record guard refused wrote nothing, so a failure of the diagnostic read
// that follows it is returned at once, cause kept, marked not applied: the
// role store does not poll its reconcile window for an unknown outcome.
func TestBuiltInRoleSeeder_ReadErrorAfterRefusalReturnsPromptly(t *testing.T) {
	for _, key := range []string{tenant.TombstonePrefix + "acme", tenant.MetadataKey("acme")} {
		t.Run(key, func(t *testing.T) {
			boom := errors.New("store unavailable")
			st := &fenceFaultStore{guardedMemKVStore: newGuardedMemKVStore(), reports: true}
			storeRecord(t, st, "acme")
			fail := func() {
				// The record is replaced, so the first guarded batch is
				// refused, and both diagnostic reads fail from here on.
				if err := st.Put(context.Background(), tenant.MetadataKey("acme"), []byte(`{"id":"acme","v":2}`)); err != nil {
					t.Fatalf("replace record: %v", err)
				}
				st.getErr, st.getErrKey = boom, key
			}
			seeder := &BuiltInRoleSeeder{shared: st, tenants: hookTenants{id: "acme", after: fail}}
			start := time.Now()
			_, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
			if took := time.Since(start); took >= 2*time.Second {
				t.Fatalf("ReconcileBuiltInRoles took %v, want the read error returned under 2s", took)
			}
			if !errors.Is(err, boom) || !errors.Is(err, kvstore.ErrNotApplied) {
				t.Fatalf("ReconcileBuiltInRoles = %v, want the read error marked kvstore.ErrNotApplied", err)
			}
			if keys := identityKeys(t, st, "acme"); len(keys) != 0 {
				t.Fatalf("writes despite a refused batch: %v", keys)
			}
		})
	}
}

// TestBuiltInRoleSeeder_ExistingTombstoneRefused: a tombstone present when
// the call begins (a retirement whose record is not yet removed, or an
// undone one a live tenant would have released) refuses the call, and no
// role is written.
func TestBuiltInRoleSeeder_ExistingTombstoneRefused(t *testing.T) {
	for _, tombstone := range [][]byte{[]byte(`{"state":"retired","deleted_at":"now"}`), []byte(`{"state":"undone"}`)} {
		t.Run(string(tombstone), func(t *testing.T) {
			shared := newGuardedMemKVStore()
			if err := shared.Put(context.Background(), tenant.TombstonePrefix+"acme", tombstone); err != nil {
				t.Fatalf("tombstone: %v", err)
			}
			// The record is still present: the delete has written its
			// tombstone and not yet removed the record.
			seeder := &BuiltInRoleSeeder{shared: shared, tenants: hookTenants{id: "acme"}}
			report, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme")
			var refused *HostRoleSeederError
			if !errors.As(err, &refused) || refused.Reason != "tenant does not exist" || refused.TenantID != "acme" {
				t.Fatalf("ReconcileBuiltInRoles = %v (%T), want the tenant answered as not existing", err, err)
			}
			if report != nil {
				t.Fatalf("report = %+v, want none", report)
			}
			if keys := identityKeys(t, shared, "acme"); len(keys) != 0 {
				t.Fatalf("a tombstoned tenant got identity writes: %v", keys)
			}
		})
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

// fenceFaultStore is a guardedMemKVStore whose Get and guarded batch can be
// made to fail, and whose batch can be made to refuse while every guard
// still holds, for driving tenantFencedKVStore's failure paths.
type fenceFaultStore struct {
	*guardedMemKVStore
	getErr error
	// getErrKey, when set, limits getErr to reads of that key.
	getErrKey string
	batchErr  error
	refuse    bool
	reports   bool
}

func (f *fenceFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil && (f.getErrKey == "" || f.getErrKey == key) {
		return nil, f.getErr
	}
	return f.guardedMemKVStore.Get(ctx, key)
}

func (f *fenceFaultStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.batchErr != nil {
		return false, f.batchErr
	}
	if f.refuse {
		return false, nil
	}
	return f.guardedMemKVStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (f *fenceFaultStore) HasGuardedBatch() bool { return f.reports }

// fencedOp is one tenantFencedKVStore write on "k": the value "k" holds
// before it (nil: absent), the value it leaves when it lands (nil: absent),
// and whether a guard of its own rides with the fence.
type fencedOp struct {
	name    string
	before  []byte
	want    []byte
	guarded bool
	call    func(ctx context.Context, f *tenantFencedKVStore) (bool, error)
}

func fencedOps() []fencedOp {
	v0, v1 := []byte("v0"), []byte("v1")
	return []fencedOp{
		{name: "Put", before: v0, want: v1, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			err := f.Put(ctx, "k", v1)
			return err == nil, err
		}},
		{name: "Delete", before: v0, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			err := f.Delete(ctx, "k")
			return err == nil, err
		}},
		{name: "PutIfAbsent", want: v1, guarded: true, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			return f.PutIfAbsent(ctx, "k", v1)
		}},
		{name: "CompareAndDelete", before: v0, guarded: true, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			return f.CompareAndDelete(ctx, "k", v0)
		}},
		{name: "CompareAndSwap", before: v0, want: v1, guarded: true, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			return f.CompareAndSwap(ctx, "k", v0, v1)
		}},
		{name: "PutAllIfUnchanged", before: v0, want: v1, guarded: true, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			return f.PutAllIfUnchanged(ctx, "k", v0, []kvstore.KV{{Key: "k", Value: v1}})
		}},
		{name: "PutAllIfAllUnchanged", before: v0, want: v1, guarded: true, call: func(ctx context.Context, f *tenantFencedKVStore) (bool, error) {
			return f.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "k", Value: v0}}, []kvstore.KV{{Key: "k", Value: v1}})
		}},
	}
}

// newFaultFenced fences tenant "acme" over a fenceFaultStore whose "k" holds
// before (absent when nil), which holds no tombstone, and whose writes are
// guarded on the tenant record storeRecord writes.
func newFaultFenced(t *testing.T, before []byte) (*fenceFaultStore, *tenantFencedKVStore) {
	t.Helper()
	ctx := context.Background()
	st := &fenceFaultStore{guardedMemKVStore: newGuardedMemKVStore(), reports: true}
	if before != nil {
		if err := st.Put(ctx, "k", before); err != nil {
			t.Fatalf("seed k: %v", err)
		}
	}
	storeRecord(t, st, "acme")
	f, err := newTenantFencedKVStore(ctx, st, "acme")
	if err != nil {
		t.Fatalf("newTenantFencedKVStore: %v", err)
	}
	if err := f.guardRecord(recordBytes("acme")); err != nil {
		t.Fatalf("guardRecord: %v", err)
	}
	return st, f
}

// assertKey fails unless key holds want in st (absent when want is nil).
func assertKey(t *testing.T, st *fenceFaultStore, key string, want []byte) {
	t.Helper()
	v, ok := st.data.Load(key)
	if want == nil {
		if ok {
			t.Fatalf("%s = %q, want absent", key, v)
		}
		return
	}
	if !ok || string(v.([]byte)) != string(want) {
		t.Fatalf("%s = %q (present %v), want %q", key, v, ok, want)
	}
}

func TestTenantFencedKVStore_WritesLandWhileTenantPresent(t *testing.T) {
	for _, op := range fencedOps() {
		t.Run(op.name, func(t *testing.T) {
			st, f := newFaultFenced(t, op.before)
			applied, err := op.call(context.Background(), f)
			if err != nil || !applied {
				t.Fatalf("%s = (%v, %v), want applied", op.name, applied, err)
			}
			assertKey(t, st, "k", op.want)
			assertKey(t, st, tenant.TombstonePrefix+"acme", nil)
		})
	}
}

func TestTenantFencedKVStore_TenantGoneWritesNothing(t *testing.T) {
	for _, op := range fencedOps() {
		t.Run(op.name, func(t *testing.T) {
			ctx := context.Background()
			st, f := newFaultFenced(t, op.before)
			if err := st.Put(ctx, tenant.TombstonePrefix+"acme", []byte(`{"deleted_at":"now"}`)); err != nil {
				t.Fatalf("tombstone: %v", err)
			}
			applied, err := op.call(ctx, f)
			var gone *HostRoleSeederError
			if !errors.As(err, &gone) || gone.TenantID != "acme" || gone.Reason != "tenant does not exist" {
				t.Fatalf("%s = (%v, %v), want the tenant answered as gone", op.name, applied, err)
			}
			if !errors.Is(err, kvstore.ErrNotApplied) {
				t.Fatalf("%s = %v, want the refusal marked kvstore.ErrNotApplied", op.name, err)
			}
			if got, want := err.Error(), "host built-in role seeder: tenant acme: tenant does not exist"; got != want {
				t.Fatalf("Error() = %q, want %q", got, want)
			}
			if applied {
				t.Fatalf("%s applied for a gone tenant", op.name)
			}
			assertKey(t, st, "k", op.before)
		})
	}
}

// A tenant record removed after guardRecord (a create undone, no
// tombstone) answers the tenant as gone; one replaced answers the record
// as changed. Neither writes.
func TestTenantFencedKVStore_RecordGuard(t *testing.T) {
	cases := []struct {
		name   string
		then   []byte
		reason string
	}{
		{name: "record removed", reason: "tenant does not exist"},
		{name: "record changed", then: []byte(`{"id":"acme","v":2}`), reason: "tenant record changed while its roles converged"},
	}
	for _, tc := range cases {
		for _, op := range fencedOps() {
			t.Run(tc.name+"/"+op.name, func(t *testing.T) {
				ctx := context.Background()
				st, f := newFaultFenced(t, op.before)
				key := tenant.MetadataKey("acme")
				if tc.then == nil {
					st.data.Delete(key)
				} else if err := st.Put(ctx, key, tc.then); err != nil {
					t.Fatalf("record: %v", err)
				}
				applied, err := op.call(ctx, f)
				var refused *HostRoleSeederError
				if !errors.As(err, &refused) || refused.TenantID != "acme" || refused.Reason != tc.reason {
					t.Fatalf("%s = (%v, %v), want refusal %q", op.name, applied, err, tc.reason)
				}
				if !errors.Is(err, kvstore.ErrNotApplied) {
					t.Fatalf("%s = %v, want the refusal marked kvstore.ErrNotApplied", op.name, err)
				}
				if applied {
					t.Fatalf("%s applied", op.name)
				}
				assertKey(t, st, "k", op.before)
			})
		}
	}
}

// A failure re-reading the record after a refused batch passes through,
// marked not applied: the refused batch wrote nothing.
func TestTenantFencedKVStore_RecordGetErrorAfterRefusalPassesThrough(t *testing.T) {
	boom := errors.New("store unavailable")
	for _, op := range fencedOps() {
		t.Run(op.name, func(t *testing.T) {
			st, f := newFaultFenced(t, op.before)
			st.refuse, st.getErr, st.getErrKey = true, boom, tenant.MetadataKey("acme")
			applied, err := op.call(context.Background(), f)
			if !errors.Is(err, boom) || !errors.Is(err, kvstore.ErrNotApplied) || applied {
				t.Fatalf("%s = (%v, %v), want the Get error marked kvstore.ErrNotApplied", op.name, applied, err)
			}
			assertKey(t, st, "k", op.before)
		})
	}
}

// A tombstone present when the store is built refuses it: any state,
// retired or undone, answers the tenant as gone.
func TestNewTenantFencedKVStore_ExistingTombstoneRefused(t *testing.T) {
	for _, tombstone := range [][]byte{[]byte(`{"state":"retired"}`), []byte(`{"state":"undone"}`), {}} {
		st := &fenceFaultStore{guardedMemKVStore: newGuardedMemKVStore(), reports: true}
		st.data.Store(tenant.TombstonePrefix+"acme", tombstone)
		f, err := newTenantFencedKVStore(context.Background(), st, "acme")
		var gone *HostRoleSeederError
		if !errors.As(err, &gone) || gone.Reason != "tenant does not exist" || f != nil {
			t.Fatalf("newTenantFencedKVStore(tombstone %q) = (%v, %v), want the tenant answered as gone", tombstone, f, err)
		}
	}
}

func TestTenantFencedKVStore_GetErrorAfterRefusalPassesThrough(t *testing.T) {
	boom := errors.New("store unavailable")
	for _, op := range fencedOps() {
		t.Run(op.name, func(t *testing.T) {
			st, f := newFaultFenced(t, op.before)
			st.refuse, st.getErr = true, boom
			applied, err := op.call(context.Background(), f)
			if !errors.Is(err, boom) || !errors.Is(err, kvstore.ErrNotApplied) || applied {
				t.Fatalf("%s = (%v, %v), want the Get error marked kvstore.ErrNotApplied", op.name, applied, err)
			}
			var gone *HostRoleSeederError
			if errors.As(err, &gone) {
				t.Fatalf("%s answered a Get error as %v", op.name, gone)
			}
			assertKey(t, st, "k", op.before)
		})
	}
}

func TestTenantFencedKVStore_BatchErrorPassesThrough(t *testing.T) {
	boom := errors.New("batch failed")
	for _, op := range fencedOps() {
		t.Run(op.name, func(t *testing.T) {
			st, f := newFaultFenced(t, op.before)
			st.batchErr = boom
			applied, err := op.call(context.Background(), f)
			if !errors.Is(err, boom) || applied {
				t.Fatalf("%s = (%v, %v), want the batch error", op.name, applied, err)
			}
			assertKey(t, st, "k", op.before)
		})
	}
}

// A batch the store refuses while the fence still holds: a guarded write
// answers not applied, as the inner store would; a write with no guard of
// its own should never be refused, so it answers an error, and never the
// tenant as gone.
func TestTenantFencedKVStore_RefusedWhileFenceHolds(t *testing.T) {
	for _, op := range fencedOps() {
		t.Run(op.name, func(t *testing.T) {
			st, f := newFaultFenced(t, op.before)
			st.refuse = true
			applied, err := op.call(context.Background(), f)
			if applied {
				t.Fatalf("%s applied a refused batch", op.name)
			}
			var gone *HostRoleSeederError
			if errors.As(err, &gone) {
				t.Fatalf("%s answered a holding fence as %v", op.name, gone)
			}
			if op.guarded {
				if err != nil {
					t.Fatalf("%s = %v, want not applied without error", op.name, err)
				}
			} else if err == nil || err.Error() != "host built-in role seeder: tenant acme: fenced write not applied" {
				t.Fatalf("%s = %v, want the fenced write reported not applied", op.name, err)
			}
			assertKey(t, st, "k", op.before)
		})
	}
}

func TestTenantFencedKVStore_OwnGuardFailsNotApplied(t *testing.T) {
	other := []byte("other")
	for _, op := range fencedOps() {
		if !op.guarded {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			st, f := newFaultFenced(t, other)
			applied, err := op.call(context.Background(), f)
			if err != nil || applied {
				t.Fatalf("%s on a changed key = (%v, %v), want not applied", op.name, applied, err)
			}
			assertKey(t, st, "k", other)
		})
	}
}

// A nil expected value matches only a present, empty value: never an
// absent key, which CompareAndSwap must not create.
func TestTenantFencedKVStore_NilExpectedRequiresPresentKey(t *testing.T) {
	ctx := context.Background()
	st, f := newFaultFenced(t, nil)
	if applied, err := f.CompareAndSwap(ctx, "k", nil, []byte("v1")); err != nil || applied {
		t.Fatalf("CompareAndSwap(absent, nil) = (%v, %v), want not applied", applied, err)
	}
	assertKey(t, st, "k", nil)
	if applied, err := f.CompareAndDelete(ctx, "k", nil); err != nil || applied {
		t.Fatalf("CompareAndDelete(absent, nil) = (%v, %v), want not applied", applied, err)
	}

	st.data.Store("k", []byte{})
	if applied, err := f.CompareAndSwap(ctx, "k", nil, []byte("v1")); err != nil || !applied {
		t.Fatalf("CompareAndSwap(empty, nil) = (%v, %v), want applied", applied, err)
	}
	assertKey(t, st, "k", []byte("v1"))
	st.data.Store("k", []byte{})
	if applied, err := f.CompareAndDelete(ctx, "k", nil); err != nil || !applied {
		t.Fatalf("CompareAndDelete(empty, nil) = (%v, %v), want applied", applied, err)
	}
	assertKey(t, st, "k", nil)
}

func TestNewTenantFencedKVStore_GetErrorPassesThrough(t *testing.T) {
	boom := errors.New("store unavailable")
	st := &fenceFaultStore{guardedMemKVStore: newGuardedMemKVStore(), getErr: boom}
	f, err := newTenantFencedKVStore(context.Background(), st, "acme")
	if !errors.Is(err, boom) || f != nil {
		t.Fatalf("newTenantFencedKVStore = (%v, %v), want the Get error", f, err)
	}
	seeder := &BuiltInRoleSeeder{shared: st, tenants: hookTenants{id: "acme"}}
	if _, err := seeder.ReconcileBuiltInRoles(context.Background(), "acme"); !errors.Is(err, boom) {
		t.Fatalf("ReconcileBuiltInRoles = %v, want the tombstone read error", err)
	}
	if keys := identityKeys(t, st, "acme"); len(keys) != 0 {
		t.Fatalf("writes despite a failed fence read: %v", keys)
	}
}

func TestTenantFencedKVStore_HasGuardedBatchReportsSharedStore(t *testing.T) {
	for _, reports := range []bool{true, false} {
		st := &fenceFaultStore{guardedMemKVStore: newGuardedMemKVStore(), reports: reports}
		f, err := newTenantFencedKVStore(context.Background(), st, "acme")
		if err != nil {
			t.Fatalf("newTenantFencedKVStore: %v", err)
		}
		if got := f.HasGuardedBatch(); got != reports {
			t.Fatalf("HasGuardedBatch = %v, want %v (the shared store's report)", got, reports)
		}
	}
}
