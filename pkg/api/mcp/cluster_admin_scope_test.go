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

// No build constraint: startMCP (so_dual_factor_test.go), mockAdminService
// (server_test.go) and callCtx, wantToolCode (tenant_isolation_test.go) are
// unconstrained.

package mcp

import (
	"sync/atomic"
	"testing"

	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestClusterAdminScope: a tenant's Admin or SO may not add or remove a
// replica, request a snapshot or drain the node over MCP. The cluster is a
// platform asset addressed by shard id, and the built-in Admin and SO roles
// grant these in every tenant.
func TestClusterAdminScope(t *testing.T) {
	ops := []struct {
		tool string
		args map[string]any
	}{
		{"qrdb_add_member", map[string]any{"shard_id": 1, "replica_id": 9, "raft_addr": "127.0.0.1:1"}},
		{"qrdb_remove_member", map[string]any{"shard_id": 1, "replica_id": 2}},
		{"qrdb_promote_member", map[string]any{"shard_id": 1, "replica_id": 2}},
		{"qrdb_transfer_leadership", map[string]any{"shard_id": 1, "replica_id": 2}},
		{"qrdb_snapshot", map[string]any{"shard_id": 1}},
		{"qrdb_drain", nil},
		// The node keyspace's compaction policy: the platform's, and its
		// compaction discards every tenant's raw history on the node.
		{"qrdb_node_compaction", nil},
		{"qrdb_update_node_compaction", map[string]any{"mode": "revision", "retainRevisions": 10}},
		// Replica state hashes cover every tenant's replicas on the node.
		{"qrdb_state_hashes", nil},
		// Starting a shard places a replica group on the cluster (#1281).
		{"qrdb_start_shard", map[string]any{"shard_id": 7, "replica_id": 1}},
	}
	roles := authtest.BuiltInRoles(t, tenantid.System, authtest.ClusterAdminTenant)
	// One server and one session per caller serve every op: the property is
	// the caller's scope, not the session's, and a TLS server and handshake
	// per op made the test 27 network setups, each under its own wall-clock
	// deadline, where 3 suffice.
	for _, c := range authtest.ClusterAdminCallers(t) {
		t.Run(c.Name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(c.Identity)
			admin := &authtest.Admin{AdminServicer: &mockAdminService{}}
			client := startMCP(t, admin, &atomic.Pointer[string]{},
				WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
			for _, op := range ops {
				t.Run(op.tool, func(t *testing.T) {
					before := admin.ClusterChanges()
					req := mcpgo.CallToolRequest{}
					req.Params.Name = op.tool
					req.Params.Arguments = op.args
					res, err := client.CallTool(callCtx(t), req)
					if err != nil {
						t.Fatalf("%s: %v", op.tool, err)
					}
					served := admin.ClusterChanges() - before
					if c.Admitted {
						if res.IsError || served != 1 {
							t.Fatalf("result=%+v, calls=%d; want served once", res, served)
						}
						return
					}
					wantToolCode(t, op.tool, res, wire.CodePermissionDenied)
					if served != 0 {
						t.Fatalf("a refused %s reached the admin service", op.tool)
					}
				})
			}
		})
	}
}
