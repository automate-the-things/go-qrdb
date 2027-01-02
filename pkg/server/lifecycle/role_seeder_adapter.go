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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// roleSeederAdapter satisfies tenant.RoleSeeder for a PREFIX tenant by
// building a role.Store scoped to the SAME "{tenantID}/" namespace
// tenant.StoreResolver.sharedFor confines every other prefix-tenant IAM
// read/write to (tenant.IdentityNamespace) -- the exact namespace `roles
// list`/`roles reconcile` read from moments after tenant.CreateTenant
// returns. It cannot simply wrap the already-constructed, non-tenant-routed
// role.RoleServicer (role.NewStore(shared), unnamespaced): that instance's
// own internal tenant-scoped KEYS still live directly on the shared store's
// root, one level of confinement short of where the ROUTED role service
// (built from a StoreResolver, itself built from n.Tenant -- this very
// tenant.CreateTenant call -- which does not exist yet) will later look.
//
// It exists at this composition layer, not in pkg/tenant, because pkg/role
// already imports pkg/tenant (for ReconcileBuiltInRoles's own tenant
// scoping and for tenant.IdentityNamespace), so pkg/tenant cannot import
// pkg/role back.
type roleSeederAdapter struct {
	shared kvstore.KVStore
}

// ReconcileBuiltInRoles implements tenant.RoleSeeder.
//
// The role store runs over the tenant's own namespace of the shared store, so
// each missing role is ONE guarded batch: its primary record, its tenant index
// and its name index. A caller racing the SAME built-in role under the SAME
// deterministic id -- a node's own registerBuiltInRoles on another replica
// while THIS CreateTenant call seeds the tenant it just created -- therefore
// sees the whole role or none of it, never a primary record whose name index
// is still missing. A shared store without a guarded batch is refused.
//
// Every write is fenced as the host role seeder's are (Codex round 2 on
// #2075): each guarded batch also requires the tenant's tombstone absent and
// its metadata record holding the bytes read here. CreateTenant calls this
// after committing the record and while it still holds the create's claim on
// the id, so the record read is this create's own. A delete that writes the
// tombstone, an undone create that removes the record, or any record
// replacing it refuses every seeding write that follows, so no role record
// lands after the tenant's teardown.
func (a roleSeederAdapter) ReconcileBuiltInRoles(ctx context.Context, tenantID string) error {
	if a.shared == nil {
		return &kvstore.NilInnerStoreError{}
	}
	if _, ok := a.shared.(kvstore.MultiGuardedBatchKVStore); !ok {
		return errSeederStoreNotAtomic
	}
	if _, ok := a.shared.(kvstore.AtomicKVStore); !ok {
		return errSeederStoreNotAtomic
	}
	fenced, err := newTenantFencedKVStore(ctx, a.shared, tenantID)
	if err != nil {
		return err
	}
	record, err := a.shared.Get(ctx, tenant.MetadataKey(tenantID))
	if err != nil {
		return err
	}
	if err := fenced.guardRecord(record); err != nil {
		return err
	}
	err = a.reconcile(ctx, fenced, tenantID)
	// The fence's refusal arrives marked not applied and wrapped by the role
	// store; the caller gets the bare *HostRoleSeederError, as from the host
	// seeder.
	var gone *HostRoleSeederError
	if errors.As(err, &gone) {
		return gone
	}
	return err
}

// reconcile seeds tenantID's built-in roles through the fenced shared store.
func (a roleSeederAdapter) reconcile(ctx context.Context, fenced kvstore.KVStore, tenantID string) error {
	ns, err := kvstore.NewNamespacedKVStore(fenced, tenant.IdentityNamespace(tenantID))
	if err != nil {
		return err
	}
	roles, err := role.NewStore(ns)
	if err != nil {
		return err
	}
	_, err = roles.ReconcileBuiltInRoles(ctx, tenantID)
	return err
}

// errSeederStoreNotAtomic is returned when the shared store cannot run the
// guarded batches and compare-and-swap writes the seeder's roles need.
var errSeederStoreNotAtomic = errors.New("lifecycle: the role seeder's shared store has no guarded batch")
