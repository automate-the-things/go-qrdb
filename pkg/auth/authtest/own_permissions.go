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
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TenantRoutedRoles is a real role service routed per tenant exactly as a node
// routes it (role.NewRoutingService), over one in-memory store per tenant,
// each holding that tenant's reconciled built-in roles. Every tenant the
// router resolves is recorded, so a test proves which tenant's IAM a call
// actually read rather than inferring it from the shape of a key.
type TenantRoutedRoles struct {
	role.RoleServicer

	mu       sync.Mutex
	stores   map[string]kvstore.KVStore
	resolved []string
}

var _ tenant.StoreResolver = (*TenantRoutedRoles)(nil)

// NewTenantRoutedRoles returns a TenantRoutedRoles serving tenantIDs. A
// tenant not in tenantIDs resolves to tenant.ErrTenantNotFound.
func NewTenantRoutedRoles(t testing.TB, tenantIDs ...string) *TenantRoutedRoles {
	t.Helper()
	r := &TenantRoutedRoles{stores: make(map[string]kvstore.KVStore, len(tenantIDs))}
	for _, id := range tenantIDs {
		kv := kvstore.NewMemoryKVStore()
		store, err := role.NewStore(kv)
		if err != nil {
			t.Fatalf("authtest: role store for %q: %v", id, err)
		}
		if _, err := store.ReconcileBuiltInRoles(context.Background(), id); err != nil {
			t.Fatalf("authtest: reconcile built-in roles for %q: %v", id, err)
		}
		r.stores[id] = kv
	}
	svc, err := role.NewRoutingService(r)
	if err != nil {
		t.Fatalf("authtest: routing role service: %v", err)
	}
	r.RoleServicer = svc
	return r
}

// Resolve implements tenant.StoreResolver and records tenantID.
func (r *TenantRoutedRoles) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resolved = append(r.resolved, tenantID)
	kv, ok := r.stores[tenantID]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return kv, nil
}

// InHome implements tenant.HomeLocator and answers what Resolve does: every
// tenant but the system tenant is routed to an in-memory store of its own,
// so it takes no identity claim.
func (r *TenantRoutedRoles) InHome(_ context.Context, tenantID string) (bool, error) {
	return !tenantid.IsSystem(tenantID), nil
}

// Resolved returns every tenant resolved so far, in order.
func (r *TenantRoutedRoles) Resolved() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.resolved)
}
