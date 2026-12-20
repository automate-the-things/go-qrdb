package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// newLiveIdentityIndex builds an identity index over store that reads the
// tenants' tombstones from it, as the daemon's index reads them from its
// tenant service: an index without a reader refuses a deletable tenant's
// claim (Codex round 3 on #2075, finding 3).
func newLiveIdentityIndex(store kvstore.KVStore) (IdentityIndex, error) {
	live, err := NewKVTenantService(store, nil)
	if err != nil {
		return nil, err
	}
	return NewIdentityIndex(store, live)
}

// requireAbsent fails the test when key holds a value in store.
func requireAbsent(t *testing.T, ctx context.Context, store kvstore.KVStore, key string) {
	t.Helper()
	value, err := store.Get(ctx, key)
	if err != nil && !isAbsent(err) {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if value != nil {
		t.Fatalf("%q = %q, want absent", key, value)
	}
}

// TestNewIdentityIndex_NoLivenessReaderRefusesDeletableTenant covers Codex
// round 3 on #2075, finding 3: an index built by NewIdentityIndex without a
// tenant service cannot read tombstones, so a writer that starts after
// RemoveTenantClaims released the tenant's claims would commit a claim the
// teardown never sees. A deletable tenant's claim is refused before any
// write; the system tenant, never torn down, still records.
func TestNewIdentityIndex_NoLivenessReaderRefusesDeletableTenant(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	index, err := NewIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}

	_, err = index.Record(ctx, IdentityUser, "u-acme", "acme")
	var ie *IdentityIndexError
	if !errors.Is(err, errIdentityIndexNoLiveness) || !errors.As(err, &ie) {
		t.Fatalf("Record(acme) err = %v, want errIdentityIndexNoLiveness in *IdentityIndexError", err)
	}
	_, err = index.(IdentityClaimFencer).ClaimFence(ctx, "acme")
	if !errors.Is(err, errIdentityIndexNoLiveness) || !errors.As(err, &ie) {
		t.Fatalf("ClaimFence(acme) err = %v, want errIdentityIndexNoLiveness in *IdentityIndexError", err)
	}
	requireAbsent(t, ctx, store, identityIndexKey(IdentityUser, "u-acme"))
	requireAbsent(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-acme"))
	requireAbsent(t, ctx, store, identityFenceKey("acme"))

	if _, err := index.Record(ctx, IdentityUser, "u-system", tenantid.System); err != nil {
		t.Fatalf("Record(system) err = %v, want nil", err)
	}
}

// TestNewIdentityIndex_LivenessReaderRefusesTombstonedTenant: with a tenant
// service over the store the tombstones live in, a tombstoned tenant's claim
// is refused with *TenantDeletedError and a live tenant's is recorded.
func TestNewIdentityIndex_LivenessReaderRefusesTombstonedTenant(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	live, err := NewKVTenantService(store, nil)
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	index, err := NewIdentityIndex(store, nil, live)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	if err := store.Put(ctx, tombstoneKey("acme"), []byte(`{}`)); err != nil {
		t.Fatalf("Put tombstone: %v", err)
	}

	var deleted *TenantDeletedError
	if _, err := index.Record(ctx, IdentityUser, "u-acme", "acme"); !errors.As(err, &deleted) {
		t.Fatalf("Record(acme) err = %v, want *TenantDeletedError", err)
	}
	if _, err := index.(IdentityClaimFencer).ClaimFence(ctx, "acme"); !errors.As(err, &deleted) {
		t.Fatalf("ClaimFence(acme) err = %v, want *TenantDeletedError", err)
	}
	requireAbsent(t, ctx, store, identityIndexKey(IdentityUser, "u-acme"))
	requireAbsent(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-acme"))

	if _, err := index.Record(ctx, IdentityUser, "u-beta", "beta"); err != nil {
		t.Fatalf("Record(beta) err = %v, want nil", err)
	}
	if _, err := index.Record(ctx, IdentityUser, "u-system", tenantid.System); err != nil {
		t.Fatalf("Record(system) err = %v, want nil", err)
	}
}

// A nil *TenantService passed as a reader is no reader: it is skipped for a
// later valid one, and alone leaves the index refusing a deletable tenant's
// claim, never panicking in deletedAt (Codex round 4 on #2075).
func TestNewIdentityIndex_TypedNilLivenessReaderSkipped(t *testing.T) {
	ctx := context.Background()
	var nilSvc *TenantService

	store := kvstoretest.NewGuardedMemoryStore()
	index, err := NewIdentityIndex(store, nilSvc)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	if _, err := index.Record(ctx, IdentityUser, "u-acme", "acme"); !errors.Is(err, errIdentityIndexNoLiveness) {
		t.Fatalf("Record(acme) with a nil service err = %v, want errIdentityIndexNoLiveness", err)
	}
	requireAbsent(t, ctx, store, identityIndexKey(IdentityUser, "u-acme"))

	live, err := NewKVTenantService(store, nil)
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	index, err = NewIdentityIndex(store, nilSvc, live)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	if _, err := index.Record(ctx, IdentityUser, "u-acme", "acme"); err != nil {
		t.Fatalf("Record(acme) with a nil then a valid service err = %v, want nil", err)
	}

	resolver, err := NewStoreResolver(kvstoretest.NewGuardedMemoryStore(), nil, nilSvc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	if l := resolver.(tombstoneSource).liveness(); l != nil {
		t.Fatalf("resolver over a nil service has reader %T, want none", l)
	}
}

// A resolved index over NewStoreResolver with a tenant service that cannot
// read tombstones (a foreign one) refuses a shared tenant's claim, which a
// writer starting after RemoveTenantClaims would otherwise commit past the
// teardown's listing; the system tenant is still served (Codex round 4 on
// #2075).
func TestNewResolvedIdentityIndex_NoLivenessReaderRefusesSharedTenant(t *testing.T) {
	ctx := context.Background()
	shared := kvstoretest.NewGuardedMemoryStore()
	resolver, err := NewStoreResolver(shared, nil, foreignTenantServicer{})
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	store, err := resolver.Resolve(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("Resolve(system): %v", err)
	}
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}

	_, err = index.Record(ctx, IdentityUser, "u-acme", "acme")
	var ie *IdentityIndexError
	if !errors.Is(err, errIdentityIndexNoLiveness) || !errors.As(err, &ie) {
		t.Fatalf("Record(acme) err = %v, want errIdentityIndexNoLiveness in *IdentityIndexError", err)
	}
	requireAbsent(t, ctx, store, identityIndexKey(IdentityUser, "u-acme"))
	requireAbsent(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-acme"))

	if _, err := index.Record(ctx, IdentityUser, "u-system", tenantid.System); err != nil {
		t.Fatalf("Record(system) err = %v, want nil", err)
	}
}


// wrappingResolver is a resolver from outside the tombstone-reader contract:
// it wraps NewStoreResolver's and forwards Resolve and InHome, as a caller's
// decorator does, but cannot carry the private reader.
type wrappingResolver struct {
	StoreResolver
	HomeLocator
}

// A resolved index over a resolver that wraps NewStoreResolver's cannot
// read tombstones, so a shared tenant's create that starts after the
// tenant's deletion completed is refused: the fence it reads is the one the
// teardown already wrote, and nothing else would stop it committing a claim
// and an entry that deletion never sees (Codex round 5 on #2075).
func TestNewResolvedIdentityIndex_WrappedResolverRefusesCreateAfterDeletion(t *testing.T) {
	for mode, build := range identityTeardownModes(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := adminCtx()
			svc := build(t)
			shared := kvstoretest.NewGuardedMemoryStore()
			resolver, err := NewStoreResolver(shared, nil, svc)
			if err != nil {
				t.Fatalf("NewStoreResolver: %v", err)
			}
			real, err := NewResolvedIdentityIndex(resolver)
			if err != nil {
				t.Fatalf("NewResolvedIdentityIndex: %v", err)
			}
			counter, err := NewIdentityCounter(resolver)
			if err != nil {
				t.Fatalf("NewIdentityCounter: %v", err)
			}
			svc.SetIdentityReleaser(real.(IdentityReleaser))
			svc.SetIdentityCounter(counter)
			if _, err := svc.CreateTenant(ctx, "acme", "acme", IsolationPrefix, testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if err := svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}

			wrapped, err := NewResolvedIdentityIndex(wrappingResolver{StoreResolver: resolver, HomeLocator: resolver.(HomeLocator)})
			if err != nil {
				t.Fatalf("NewResolvedIdentityIndex(wrapped): %v", err)
			}
			if _, err := wrapped.Record(ctx, IdentityRole, "r-late", "acme"); !errors.Is(err, errIdentityIndexNoLiveness) {
				t.Fatalf("Record after deletion through a wrapped resolver = %v, want errIdentityIndexNoLiveness", err)
			}
			requireAbsent(t, ctx, shared, identityIndexKey(IdentityRole, "r-late"))
			requireAbsent(t, ctx, shared, identityTenantEntryKey("acme", IdentityRole, "r-late"))
		})
	}
}
