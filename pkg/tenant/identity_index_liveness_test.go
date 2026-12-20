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
