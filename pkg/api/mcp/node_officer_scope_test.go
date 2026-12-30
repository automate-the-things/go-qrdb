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

// The node barrier's Security Officer registry over a real MCP session, with
// the tool-authorization middleware running a REAL rbac.RBACAuthorizer over
// the REAL built-in roles. The only double is the authenticator.
//
// No build constraint: startBarrierMCP (so_dual_factor_test.go) and callCtx,
// wantToolCode (tenant_isolation_test.go) are unconstrained.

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

// TestNodeOfficerScope: the node barrier is a platform singleton, so only the
// system tenant may register, list or revoke its unseal or recovery holders.
// A tenant's SO, and a tenant Admin its own tenant granted the holder
// permissions, are refused before the barrier service is reached.
func TestNodeOfficerScope(t *testing.T) {
	register := map[string]any{"username": "planted", "csr_pem": "csr"}
	ops := []struct {
		tool string
		args map[string]any
		hits func(b *authtest.Barrier) int64
	}{
		{"qrdb_barrier_officer_register", register, (*authtest.Barrier).OfficerRegistrations},
		{"qrdb_barrier_recovery_officer_register", register, (*authtest.Barrier).RecoveryOfficerRegistrations},
		{"qrdb_barrier_officer_list", nil, (*authtest.Barrier).OfficerReads},
		// Revocation is a rekey that removes a holder; the service checks
		// the SO PIN.
		{"qrdb_barrier_officer_revoke", map[string]any{"domain": "unseal", "username": "bob", "so_pin": soTestPIN}, (*authtest.Barrier).Revocations},
	}
	for _, op := range ops {
		roles := authtest.BuiltInRoles(t, tenantid.System, authtest.NodeOfficerTenant)
		for _, c := range authtest.NodeOfficerCallers(t, roles) {
			t.Run(op.tool+"/"+c.Name, func(t *testing.T) {
				caller := authtest.NewFixedAuthenticator(c.Identity)
				barrier := &authtest.Barrier{PINs: authtest.BarrierPINBackend(t, soTestPIN)}
				client := startBarrierMCP(t, authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users())), nil, barrier, &atomic.Pointer[string]{})

				req := mcpgo.CallToolRequest{}
				req.Params.Name = op.tool
				req.Params.Arguments = op.args
				res, err := client.CallTool(callCtx(t), req)
				if err != nil {
					t.Fatalf("%s: %v", op.tool, err)
				}
				if c.Admitted {
					if res.IsError || op.hits(barrier) != 1 {
						t.Fatalf("result=%+v, calls=%d; want served once", res, op.hits(barrier))
					}
					return
				}
				wantToolCode(t, op.tool, res, wire.CodePermissionDenied)
				if op.hits(barrier) != 0 {
					t.Fatalf("a refused %s reached the node barrier", op.tool)
				}
			})
		}
	}
}
