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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestClusterAdminScope: over the REAL built-in roles, the embedded
// RBACClient admits the system tenant's Admin to add or remove a replica,
// request a snapshot, drain the node and read or set the node keyspace's
// compaction policy and read replica state hashes, and denies a tenant's
// Admin and SO,
// whose built-in roles carry the same grants. It pins the authorization
// decision an embedder asks for, not a gate: the embedded transport's own
// admin methods run in-process for a trusted embedder and authorize nothing
// themselves.
func TestClusterAdminScope(t *testing.T) {
	roles := authtest.BuiltInRoles(t, tenantid.System, authtest.ClusterAdminTenant)
	tr := newRBACTransport(t, roles)
	for _, perm := range []permission.Permission{
		permission.AdminAddMember, permission.AdminSystemNode, permission.AdminRemoveMember,
		permission.AdminSnapshot, permission.AdminDrain,
		// The node keyspace's compaction policy: the built-in Admin role
		// carries it in every tenant, and only the system tenant's holder
		// may use it.
		permission.AdminNodeCompaction,
		// Replica state hashes read every replica the node runs, isolated
		// tenants' included: the same grant and the same confinement.
		permission.AdminStateHash,
		// Withdrawing a feature decides the cluster's rollback, which no
		// tenant owns: the same grant and the same confinement.
		permission.AdminFeatureWithdraw,
		// Starting a shard places a replica group on the cluster (#1281).
		permission.AdminStartShard,
	} {
		for _, c := range authtest.ClusterAdminCallers(t) {
			t.Run(string(perm)+"/"+c.Name, func(t *testing.T) {
				id := &transport.Identity{Subject: c.Identity.Subject, TenantID: c.Identity.TenantID, Roles: c.Identity.Roles}
				ctx := tenant.WithTenantID(context.Background(), id.TenantID)
				err := tr.RBACClient().Authorize(ctx, id, permission.Resource(perm), permission.Action(perm))
				if c.Admitted {
					if err != nil {
						t.Fatalf("Authorize: %v", err)
					}
					return
				}
				var denied *rbac.PermissionDeniedError
				if !errors.As(err, &denied) {
					t.Fatalf("Authorize = %T (%v), want *rbac.PermissionDeniedError", err, err)
				}
			})
		}
	}
}
