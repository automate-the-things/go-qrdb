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

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// withHome gives the node a home group for every tenant.
func (n *transferNode) withHome(t *testing.T) *KVService {
	t.Helper()
	home, ok := NewKVService(newTransferGroup(), 1).(*KVService)
	require.True(t, ok)
	n.store.Home = func(context.Context, string) (ReclaimKV, error) { return home, nil }
	return home
}

// stamps returns acme's stamp in the system group, the catalog's store and,
// when it is not nil, the home group.
func (n *transferNode) stamps(t *testing.T, home *KVService) []string {
	t.Helper()
	catalog, err := n.catalog.Get(t.Context(), ProvisionStampKey("acme"))
	require.NoError(t, err)
	all := []string{n.stamp(t, "acme"), string(catalog)}
	if home != nil {
		value, _, err := readMarker(t.Context(), home, ProvisionStampKey("acme"))
		require.NoError(t, err)
		all = append(all, string(value))
	}
	return all
}

// requireClaimed proves that every store has the stamp of one cleanup, and
// returns it.
func (n *transferNode) requireClaimed(t *testing.T, home *KVService) string {
	t.Helper()
	all := n.stamps(t, home)
	require.True(t, heldByCleanup([]byte(all[0])), "stamped with %s", all[0])
	for _, stamp := range all {
		require.Equal(t, all[0], stamp)
	}
	return all[0]
}

// abandonImport imports acme with one leased database and gives up.
func (n *transferNode) abandonImport(t *testing.T) {
	t.Helper()
	data := snapshotOf(t, map[int64]tenantSnapshotLease{7: {TTL: 600}},
		tenantDatabasePair{Key: []byte("a"), Value: []byte("1")},
		tenantDatabasePair{Key: []byte("b"), Value: []byte("2"), Lease: 7})
	_, err := n.importTenant(t, func(ctx context.Context) error {
		if err := n.store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
			return err
		}
		return errTransferTest
	})
	require.ErrorIs(t, err, errTransferTest)
}

// requireImported proves that what abandonImport left is all there.
func (n *transferNode) requireImported(t *testing.T) {
	t.Helper()
	n.requireProvisioning(t)
	names, err := n.databases.TenantDatabases(t.Context(), "acme")
	require.NoError(t, err)
	assert.Equal(t, []string{"orders"}, names)
	pairs, leases := n.read(t, "acme", "orders")
	assert.Equal(t, map[string]string{"a": "1", "b": "2"}, pairs)
	require.Contains(t, leases, "b")
	l, err := NewLeaseService(n.views.host("acme", "orders"), 1).TimeToLive(t.Context(), leases["b"])
	require.NoError(t, err, "the lease is gone")
	assert.Positive(t, l.RemainingTTL)
	_, err = n.deps.Users.GetUserByUsername(t.Context(), "acme", "admin")
	require.NoError(t, err, "the first admin is gone")
}

func requireCleanupRefused(t *testing.T, err error) {
	t.Helper()
	var refused *tenant.ProvisionCleanupRefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "acme", refused.TenantID)
}

func TestProvisionCleanup_ClaimsStampsAndRemovesNothing(t *testing.T) {
	t.Run("an abandoned import", func(t *testing.T) {
		for name, isolated := range map[string]bool{"without a home": false, "with a home": true} {
			t.Run(name, func(t *testing.T) {
				n := newTransferNode(t)
				var home *KVService
				if isolated {
					home = n.withHome(t)
				}
				n.abandonImport(t)
				cleanup := &ProvisionCleanup{Store: n.store}

				requireCleanupRefused(t, cleanup.Run(t.Context(), "acme"))
				first := n.requireClaimed(t, home)
				n.requireImported(t)

				requireCleanupRefused(t, cleanup.Run(t.Context(), "acme"))
				assert.NotEqual(t, first, n.requireClaimed(t, home), "the second run made no claim of its own")
				n.requireImported(t)
			})
		}
	})

	t.Run("an import that is still running", func(t *testing.T) {
		n := newTransferNode(t)
		home := n.withHome(t)
		data := snapshotOf(t, nil, tenantDatabasePair{Key: []byte("k"), Value: []byte("v")})
		var claim string
		_, err := n.importTenant(t, func(ctx context.Context) error {
			require.NoError(t, n.store.RestoreTenantDatabase(ctx, "acme", "before", data))
			requireCleanupRefused(t, (&ProvisionCleanup{Store: n.store}).Run(t.Context(), "acme"))
			claim = n.requireClaimed(t, home)
			requireSuperseded(t, n.store.RestoreTenantDatabase(ctx, "acme", "after", data))
			return nil
		})
		requireSuperseded(t, err)
		n.requireProvisioning(t)
		names, err := n.databases.TenantDatabases(t.Context(), "acme")
		require.NoError(t, err)
		assert.Equal(t, []string{"before"}, names)
		assert.Equal(t, claim, n.requireClaimed(t, home), "the import stamped over the cleanup")
	})

	t.Run("a tenant without a fence", func(t *testing.T) {
		n := newTransferNode(t)
		_, err := n.importTenant(t, noRestore)
		require.NoError(t, err)
		before := n.stamps(t, nil)
		require.NoError(t, (&ProvisionCleanup{Store: n.store}).Run(t.Context(), "acme"))
		n.requireActive(t)
		assert.Equal(t, before, n.stamps(t, nil))
	})
}

func requireSuperseded(t *testing.T, err error) {
	t.Helper()
	var superseded *tenant.ProvisionSupersededError
	require.ErrorAs(t, err, &superseded)
	assert.Equal(t, "acme", superseded.TenantID)
}

// A cleanup that cannot stamp every store leaves the fence to the import,
// which can still finish.
func TestProvisionCleanup_RefusedBeforeTheTakeover(t *testing.T) {
	unavailable := func(t *testing.T, err error) {
		t.Helper()
		var refused *tenant.ProvisionFenceUnavailableError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, "acme", refused.TenantID)
	}
	for name, tc := range map[string]struct {
		change func(store *TenantTransferStore)
		check  func(t *testing.T, err error)
	}{
		"the system group does not compare": {
			func(store *TenantTransferStore) { store.System = struct{ ReclaimKV }{store.System} }, unavailable,
		},
		"the catalog's store does not compare": {
			func(store *TenantTransferStore) { store.CatalogStore = nil }, unavailable,
		},
		"the home group does not compare": {
			func(store *TenantTransferStore) {
				home, _ := store.Home(context.Background(), "acme")
				store.Home = func(context.Context, string) (ReclaimKV, error) { return struct{ ReclaimKV }{home}, nil }
			}, unavailable,
		},
		"the home cannot be reached": {
			func(store *TenantTransferStore) {
				store.Home = func(context.Context, string) (ReclaimKV, error) { return nil, errTransferTest }
			},
			func(t *testing.T, err error) {
				t.Helper()
				require.ErrorIs(t, err, errTransferTest)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			n := newTransferNode(t)
			home := n.withHome(t)
			_, err := n.importTenant(t, func(context.Context) error {
				before := n.stamps(t, home)
				broken := *n.store
				tc.change(&broken)
				tc.check(t, (&ProvisionCleanup{Store: &broken}).Run(t.Context(), "acme"))
				assert.Equal(t, before, n.stamps(t, home))
				return nil
			})
			require.NoError(t, err)
			n.requireActive(t)
		})
	}
}

// catalogStampFunc stands in for a catalog in a store of its own.
type catalogStampFunc func(ctx context.Context, tenantID string, stamp kvstore.Guard) error

func (f catalogStampFunc) StampProvision(ctx context.Context, tenantID string, stamp kvstore.Guard) error {
	return f(ctx, tenantID, stamp)
}

func TestProvisionCleanup_CatalogStamp(t *testing.T) {
	// run cleans an abandoned import up with a catalog that answers through
	// stamp, which gets the number of the call and the real catalog.
	run := func(t *testing.T, ctx context.Context, stamp func(n *transferNode, call int, real func() error) error) (*transferNode, int, error) {
		t.Helper()
		n := newTransferNode(t)
		n.abandonImport(t)
		calls := 0
		hooked := *n.store
		hooked.Catalog = catalogStampFunc(func(ctx context.Context, tenantID string, guard kvstore.Guard) error {
			calls++
			return stamp(n, calls, func() error { return n.store.Catalog.StampProvision(ctx, tenantID, guard) })
		})
		err := (&ProvisionCleanup{Store: &hooked}).Run(ctx, "acme")
		return n, calls, err
	}

	t.Run("a lost swap is tried again", func(t *testing.T) {
		n, calls, err := run(t, t.Context(), func(_ *transferNode, call int, real func() error) error {
			if call == 1 {
				return &tenant.ProvisionSupersededError{TenantID: "acme"}
			}
			return real()
		})
		requireCleanupRefused(t, err)
		assert.Equal(t, 2, calls)
		n.requireClaimed(t, nil)
		n.requireImported(t)
	})
	t.Run("a failure is returned", func(t *testing.T) {
		n, calls, err := run(t, t.Context(), func(*transferNode, int, func() error) error { return errTransferTest })
		require.ErrorIs(t, err, errTransferTest)
		assert.Equal(t, 1, calls)

		// The claim stands, and a repeated run finishes the stamps.
		requireCleanupRefused(t, (&ProvisionCleanup{Store: n.store}).Run(t.Context(), "acme"))
		n.requireClaimed(t, nil)
		n.requireImported(t)
	})
	t.Run("the caller gives up", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		_, calls, err := run(t, ctx, func(*transferNode, int, func() error) error {
			cancel()
			return &tenant.ProvisionSupersededError{TenantID: "acme"}
		})
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 1, calls)
	})
	t.Run("another cleanup takes the fence", func(t *testing.T) {
		var successor string
		n, _, err := run(t, t.Context(), func(n *transferNode, _ int, real func() error) error {
			requireCleanupRefused(t, (&ProvisionCleanup{Store: n.store}).Run(t.Context(), "acme"))
			successor = n.requireClaimed(t, nil)
			return &tenant.ProvisionSupersededError{TenantID: "acme"}
		})
		requireSuperseded(t, err)
		assert.Equal(t, successor, n.requireClaimed(t, nil), "the older cleanup stamped over its successor")
		n.requireImported(t)
	})
}
