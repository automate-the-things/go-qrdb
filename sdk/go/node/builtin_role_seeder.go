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

package node

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// BuiltInRoleSeeder creates or reconciles a tenant's built-in role set on
// behalf of the in-process host that built this node (owner ruling 1957),
// without the host holding roles:create or security-officer rights. It is
// handed out only by Node.BuiltInRoleSeeder, to the code that composed the
// node: no network transport, route or tool reaches it, and the remote
// ReconcileBuiltInRoles keeps its permission checks unchanged.
//
// go-qrdb owns the definitions: the host names only the tenant. Each call
// seeds every absent built-in, re-permissions every drifted one, never
// touches a custom role, writes nothing when the tenant already agrees, and
// is audited under lifecycle.HostRoleSeederPrincipal.
type BuiltInRoleSeeder struct {
	n *Node
}

// BuiltInRoleSeeder returns the node's host-side built-in role seeder, or
// nil when the node has no service graph (not booted, or Closed): like the
// node's other service accessors, it never hands out a handle onto a
// stopped graph. A seeder obtained earlier refuses every call made after
// Close with *lifecycle.HostRoleSeederError, as does a nil seeder.
func (n *Node) BuiltInRoleSeeder() *BuiltInRoleSeeder {
	if n == nil || n.svcNode.Load() == nil {
		return nil
	}
	return &BuiltInRoleSeeder{n: n}
}

// ReconcileBuiltInRoles converges tenantID's built-in roles onto the build's
// definitions. It resolves the node's current services at each call, so a
// seeder obtained once keeps working across a data-plane rebuild. It returns
// *lifecycle.HostRoleSeederError for an empty or invalid tenant id, for a
// tenant that does not exist (never provisioned, or deleted), and on a
// node whose services are not composed.
func (s *BuiltInRoleSeeder) ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*role.ReconcileReport, error) {
	if s == nil || s.n == nil {
		return (*lifecycle.Node)(nil).BuiltInRoleSeeder().ReconcileBuiltInRoles(ctx, tenantID)
	}
	return s.n.svcNode.Load().BuiltInRoleSeeder().ReconcileBuiltInRoles(ctx, tenantID)
}
