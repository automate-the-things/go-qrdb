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

package group

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// routeResolver resolves a tenant to its own store when it has one (a
// dedicated-isolation tenant behind its barrier), else to the shared store,
// and refuses a sealed tenant with tenant.ErrTenantSealed.
type routeResolver struct {
	shared  kvstore.KVStore
	tenants map[string]kvstore.KVStore
	// prefixed are shared (prefix) tenants: each resolves to a view of its
	// own, as a namespaced view of the shared store is in production.
	prefixed map[string]kvstore.KVStore
	sealed   map[string]bool
}

func (r *routeResolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if r.sealed[tenantID] {
		return nil, tenant.ErrTenantSealed
	}
	if kv, ok := r.tenants[tenantID]; ok {
		return kv, nil
	}
	if kv, ok := r.prefixed[tenantID]; ok {
		return kv, nil
	}
	return r.shared, nil
}

func newRouted(t *testing.T) (*routeResolver, GroupServicer) {
	t.Helper()
	resolver := &routeResolver{
		shared:  kvstoretest.NewGuardedMemoryStore(),
		tenants: map[string]kvstore.KVStore{"vault": kvstore.NewMemoryKVStore()},
		sealed:  map[string]bool{},
	}
	svc, err := NewRoutingService(resolver, WithMemberRevoker(&recordingRevoker{}))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	return resolver, svc
}

func TestNewRoutingGroupService_NilResolver(t *testing.T) {
	if _, err := NewRoutingService(nil); err == nil {
		t.Fatal("NewRoutingService(nil) succeeded")
	}
}

// A dedicated-isolation tenant's group is written inside its own store, not
// the shared one, and every by-id operation reaches it there.
func TestRoutingGroupService_BarrierTenantUsesOwnStore(t *testing.T) {
	resolver, svc := newRouted(t)
	ctx := tenant.WithTenantID(context.Background(), "vault")
	g, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "vault", Name: "keepers"})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	own, err := NewStore(resolver.tenants["vault"])
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if _, err := own.GetGroup(ctx, g.ID); err != nil {
		t.Fatalf("group not in the tenant's own store: %v", err)
	}
	shared, err := NewStore(resolver.shared)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	var nf *GroupNotFoundError
	if _, err := shared.GetGroup(ctx, g.ID); !errors.As(err, &nf) {
		t.Fatalf("group leaked into the shared store: %v", err)
	}
	// No id of the tenant reaches the shared store.
	if keys, err := resolver.shared.List(ctx, "__sys:identity_idx/"); err != nil || len(keys) != 0 {
		t.Fatalf("shared store identity index keys = %v, %v; want none for an isolated tenant", keys, err)
	}
	if got, err := svc.GetGroup(ctx, g.ID); err != nil || got.Name != "keepers" {
		t.Fatalf("GetGroup = %+v, %v", got, err)
	}
	if got, err := svc.GetGroupByName(ctx, "vault", "keepers"); err != nil || got.ID != g.ID {
		t.Fatalf("GetGroupByName = %+v, %v", got, err)
	}
	desc := "vault keepers"
	if got, err := svc.UpdateGroup(ctx, &UpdateGroupRequest{ID: g.ID, Description: &desc}); err != nil || got.Description != desc {
		t.Fatalf("UpdateGroup = %+v, %v", got, err)
	}
	if list, err := svc.ListGroups(ctx, &ListGroupsRequest{TenantID: "vault"}); err != nil || list.Total != 1 {
		t.Fatalf("ListGroups = %+v, %v", list, err)
	}
	acme := tenant.WithTenantID(context.Background(), "acme")
	if list, err := svc.ListGroups(acme, &ListGroupsRequest{TenantID: "acme"}); err != nil || list.Total != 0 {
		t.Fatalf("acme ListGroups = %+v, %v, want empty", list, err)
	}
	if _, err := svc.GetGroup(acme, g.ID); !errors.As(err, &nf) {
		t.Fatalf("acme GetGroup = %v, want *GroupNotFoundError", err)
	}
	if err := svc.DeleteGroup(ctx, g.ID); err != nil {
		t.Fatalf("DeleteGroup: %v", err)
	}
	if _, err := own.GetGroup(ctx, g.ID); !errors.As(err, &nf) {
		t.Fatalf("group after delete = %v, want *GroupNotFoundError", err)
	}
}

// A sealed tenant's groups fail closed: no read, update, delete or list
// reaches anywhere else.
func TestRoutingGroupService_SealedTenantFailsClosed(t *testing.T) {
	resolver, svc := newRouted(t)
	ctx := tenant.WithTenantID(context.Background(), "vault")
	g, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "vault", Name: "keepers"})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	resolver.sealed["vault"] = true
	if _, err := svc.GetGroup(ctx, g.ID); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("GetGroup = %v, want ErrTenantSealed", err)
	}
	if _, err := svc.GetGroupByName(ctx, "vault", "keepers"); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("GetGroupByName = %v, want ErrTenantSealed", err)
	}
	if _, err := svc.UpdateGroup(ctx, &UpdateGroupRequest{ID: g.ID}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("UpdateGroup = %v, want ErrTenantSealed", err)
	}
	if err := svc.DeleteGroup(ctx, g.ID); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("DeleteGroup = %v, want ErrTenantSealed", err)
	}
	if _, err := svc.ListGroups(ctx, &ListGroupsRequest{TenantID: "vault"}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("ListGroups = %v, want ErrTenantSealed", err)
	}
	if _, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "vault", Name: "more"}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("CreateGroup = %v, want ErrTenantSealed", err)
	}
}

// A delete of an id the tenant does not hold is a not-found, for an id that
// never existed and for one already deleted.
func TestRoutingGroupService_DeleteOfAnAbsentGroupIsNotFound(t *testing.T) {
	_, svc := newRouted(t)
	ctx := tenant.WithTenantID(context.Background(), "vault")
	g, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "vault", Name: "keepers"})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if err := svc.DeleteGroup(ctx, g.ID); err != nil {
		t.Fatalf("DeleteGroup: %v", err)
	}
	wantErr[*GroupNotFoundError](t, "second DeleteGroup", svc.DeleteGroup(ctx, g.ID))
	wantErr[*GroupNotFoundError](t, "DeleteGroup unknown", svc.DeleteGroup(ctx, "no-such-group"))
}

// identityIndexTrap fails, and records, every operation on an identity index
// key, so a by-id call that consulted the index could not succeed over it.
type identityIndexTrap struct {
	*kvstoretest.GuardedMemoryStore
	touched []string
}

func (s *identityIndexTrap) check(key string) error {
	if strings.HasPrefix(key, "__sys:identity_idx/") {
		s.touched = append(s.touched, key)
		return errFault
	}
	return nil
}

func (s *identityIndexTrap) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.check(key); err != nil {
		return nil, err
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

func (s *identityIndexTrap) Put(ctx context.Context, key string, value []byte) error {
	if err := s.check(key); err != nil {
		return err
	}
	return s.GuardedMemoryStore.Put(ctx, key, value)
}

func (s *identityIndexTrap) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := s.check(key); err != nil {
		return false, err
	}
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *identityIndexTrap) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := s.check(key); err != nil {
		return false, err
	}
	return s.GuardedMemoryStore.CompareAndDelete(ctx, key, expected)
}

func (s *identityIndexTrap) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	for _, w := range writes {
		if err := s.check(w.Key); err != nil {
			return false, err
		}
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// newTrapped returns a routed service over the prefix tenants acme and
// globex, and the shared store that refuses identity index keys.
func newTrapped(t *testing.T) (*routeResolver, *identityIndexTrap, GroupServicer) {
	t.Helper()
	shared := &identityIndexTrap{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	resolver := &routeResolver{
		shared: shared,
		prefixed: map[string]kvstore.KVStore{
			"acme":   kvstoretest.NewGuardedMemoryStore(),
			"globex": kvstoretest.NewGuardedMemoryStore(),
		},
	}
	svc, err := NewRoutingService(resolver, WithMemberRevoker(&recordingRevoker{}))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	return resolver, shared, svc
}

// A by-id call works in the caller's own tenant only: a caller of the system
// tenant, naming none, gets not-found for the id of a group in a prefix
// tenant, the group is unchanged, and no identity index key is used.
func TestRouted_ByID_ResolvesInCallersTenantOnly(t *testing.T) {
	_, shared, svc := newTrapped(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	g, err := svc.CreateGroup(acme, &CreateGroupRequest{TenantID: "acme", Name: "keepers"})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	_, token, err := svc.ClaimGroup(acme, g.ID, ClaimMember, nil)
	if err != nil {
		t.Fatalf("ClaimGroup: %v", err)
	}

	sys := context.Background()
	changed := "changed"
	_, err = svc.GetGroup(sys, g.ID)
	wantErr[*GroupNotFoundError](t, "GetGroup by a system-tenant caller", err)
	_, err = svc.UpdateGroup(sys, &UpdateGroupRequest{ID: g.ID, Description: &changed})
	wantErr[*GroupNotFoundError](t, "UpdateGroup by a system-tenant caller", err)
	_, _, err = svc.ClaimGroup(sys, g.ID, ClaimMember, nil)
	wantErr[*GroupNotFoundError](t, "ClaimGroup by a system-tenant caller", err)
	wantErr[*GroupNotFoundError](t, "DeleteGroup by a system-tenant caller", svc.DeleteGroup(sys, g.ID))
	// A release of a claim that is not there does nothing, by contract.
	if rerr := svc.ReleaseClaim(sys, g.ID, token); rerr != nil {
		t.Fatalf("ReleaseClaim by a system-tenant caller = %v, want nil", rerr)
	}

	got, err := svc.GetGroup(acme, g.ID)
	if err != nil {
		t.Fatalf("GetGroup in the group's own tenant: %v", err)
	}
	if got.Description != "" {
		t.Fatalf("Description = %q, want it unchanged", got.Description)
	}
	// The release succeeds only while the claim is still held.
	if rerr := svc.ReleaseClaim(acme, g.ID, token); rerr != nil {
		t.Fatalf("ReleaseClaim in the group's own tenant: %v", rerr)
	}
	if derr := svc.DeleteGroup(acme, g.ID); derr != nil {
		t.Fatalf("DeleteGroup in the group's own tenant: %v", derr)
	}
	if len(shared.touched) != 0 {
		t.Fatalf("identity index keys used: %v, want none", shared.touched)
	}
}

// An id belongs to its tenant: with one id in two tenants each call works on
// the record of the tenant it runs in, and a caller cannot name another.
func TestRouted_ByID_NamedTenant(t *testing.T) {
	resolver, _, svc := newTrapped(t)
	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")
	g, err := svc.CreateGroup(acme, &CreateGroupRequest{TenantID: "acme", Name: "keepers"})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	// Group ids are generated, so the second record is written directly.
	twin, err := json.Marshal(&Group{ID: g.ID, TenantID: "globex", Name: "twins"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if perr := resolver.prefixed["globex"].Put(globex, primaryKey(g.ID), twin); perr != nil {
		t.Fatalf("seed globex: %v", perr)
	}

	for want, ctx := range map[string]context.Context{"keepers": acme, "twins": globex} {
		got, gerr := svc.GetGroup(ctx, g.ID)
		if gerr != nil || got.Name != want {
			t.Fatalf("GetGroup = (%+v, %v), want %s", got, gerr, want)
		}
	}

	_, err = svc.ListGroups(acme, &ListGroupsRequest{TenantID: "globex"})
	wantErr[*tenant.CrossTenantDeniedError](t, "ListGroups naming another tenant", err)
	_, err = svc.GetGroupByName(acme, "globex", "twins")
	wantErr[*tenant.CrossTenantDeniedError](t, "GetGroupByName naming another tenant", err)

	if derr := svc.DeleteGroup(acme, g.ID); derr != nil {
		t.Fatalf("DeleteGroup in acme: %v", derr)
	}
	_, err = svc.GetGroup(acme, g.ID)
	wantErr[*GroupNotFoundError](t, "GetGroup in acme after its delete", err)
	if _, gerr := svc.GetGroup(globex, g.ID); gerr != nil {
		t.Fatalf("GetGroup in globex after acme's delete: %v", gerr)
	}
}

func TestRoutingGroupService_ClaimReleaseAndRevoke(t *testing.T) {
	resolver := &routeResolver{
		shared:  kvstoretest.NewGuardedMemoryStore(),
		tenants: map[string]kvstore.KVStore{"vault": kvstore.NewMemoryKVStore()},
		sealed:  map[string]bool{},
	}
	svc, err := NewRoutingService(resolver, WithMemberRevoker(&recordingRevoker{}),
		WithRoleLookup(stubRoles{r: &role.Role{ID: "r1", TenantID: "vault"}}))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	ctx := tenant.WithTenantID(context.Background(), "vault")
	g, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "vault", Name: "keepers", RoleIDs: []string{"r1"}})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	_, token, err := svc.ClaimGroup(ctx, g.ID, ClaimMember, nil)
	if err != nil {
		t.Fatalf("ClaimGroup: %v", err)
	}
	if err := svc.ReleaseClaim(ctx, g.ID, token); err != nil {
		t.Fatalf("ReleaseClaim: %v", err)
	}
	if _, _, err := svc.ClaimGroup(ctx, "no-such-group", ClaimMember, nil); err == nil {
		t.Fatal("ClaimGroup of an unknown id succeeded")
	}
	if err := svc.ReleaseClaim(ctx, "no-such-group", "tok"); err != nil {
		t.Fatalf("ReleaseClaim of an unknown id = %v, want nil", err)
	}

	revoker, err := NewRoutingRoleRevoker(resolver)
	if err != nil {
		t.Fatalf("NewRoutingRoleRevoker: %v", err)
	}
	if n, err := revoker.RevokeRole(ctx, "vault", "r1"); err != nil || n != 1 {
		t.Fatalf("RevokeRole = %d, %v; want 1, nil", n, err)
	}
	if got, err := svc.GetGroup(ctx, g.ID); err != nil || len(got.RoleIDs) != 0 {
		t.Fatalf("group after RevokeRole = %+v, %v; want no roles", got, err)
	}

	routed := svc.(*routingGroupService)
	inner, err := NewStore(resolver.shared)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	routed.stores.Store(resolver.shared, struct{ GroupServicer }{inner})
	_, err = routed.RevokeRole(tenant.WithTenantID(context.Background(), "acme"), "acme", "r1")
	wantErr[*StoreError](t, "RevokeRole through a non-revoker", err)

	resolver.sealed["vault"] = true
	if _, _, err := svc.ClaimGroup(ctx, g.ID, ClaimMember, nil); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("sealed ClaimGroup = %v", err)
	}
	if err := svc.ReleaseClaim(ctx, g.ID, token); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("sealed ReleaseClaim = %v", err)
	}
	_, err = revoker.RevokeRole(ctx, "vault", "r1")
	wantErr[*StoreError](t, "sealed RevokeRole", err)
}

type resolverFunc func(ctx context.Context, tenantID string) (kvstore.KVStore, error)

func (f resolverFunc) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	return f(ctx, tenantID)
}

// uncomparableKV is an atomic store whose value cannot key a map.
type uncomparableKV struct {
	*kvstoretest.GuardedMemoryStore
	_ []int
}

func TestRoutingGroupService_StoreForAndNilRequests(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	kv := uncomparableKV{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc, err := NewRoutingService(resolverFunc(func(context.Context, string) (kvstore.KVStore, error) { return kv, nil }))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	g, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "acme", Name: "eng"})
	if err != nil {
		t.Fatalf("CreateGroup over an uncomparable store: %v", err)
	}
	if got, err := svc.GetGroup(ctx, g.ID); err != nil || got.Name != "eng" {
		t.Fatalf("GetGroup = %+v, %v", got, err)
	}
	_, err = svc.CreateGroup(ctx, nil)
	wantErr[*ValidationError](t, "CreateGroup(nil)", err)
	_, err = svc.ListGroups(ctx, nil)
	wantErr[*ValidationError](t, "ListGroups(nil)", err)
	_, err = svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: "other", Name: "x"})
	wantErr[*tenant.CrossTenantDeniedError](t, "cross-tenant CreateGroup", err)
	if _, err := svc.GetGroup(ctx, "no-such-group"); err == nil {
		t.Fatal("GetGroup unknown succeeded")
	}
	if _, err := svc.UpdateGroup(ctx, &UpdateGroupRequest{ID: "no-such-group"}); err == nil {
		t.Fatal("UpdateGroup unknown succeeded")
	}
	if _, err := svc.UpdateGroup(ctx, nil); err == nil {
		t.Fatal("UpdateGroup(nil) succeeded")
	}
	_, err = svc.GetGroupByName(ctx, "acme", "nobody")
	wantErr[*GroupNotFoundError](t, "GetGroupByName unknown", err)

	na, err := NewRoutingService(resolverFunc(func(context.Context, string) (kvstore.KVStore, error) {
		return nonAtomicKV{KVStore: kvstore.NewMemoryKVStore()}, nil
	}))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	if _, err := na.ListGroups(ctx, &ListGroupsRequest{TenantID: "acme"}); !errors.Is(err, ErrStoreNotAtomic) {
		t.Fatalf("ListGroups over a non-atomic store = %v", err)
	}
}
