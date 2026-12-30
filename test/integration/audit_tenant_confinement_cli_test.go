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

//go:build integration

// audit_tenant_confinement_cli_test.go proves `qrdb audit query --tenant-id`
// is confined to the caller's own tenant on every transport (go-qrdb#572),
// driven through the real client CLI binary (cmd/qrdb) against a live
// qrdbd node -- the CLI-and-real-daemon counterpart to the per-transport
// unit coverage of tenant.ConfineAuditFilter
// (pkg/api/{rest,grpc,quic,mcp}/..._test.go, sdk/go/transport/embedded).
// A tenant identity naming a foreign tenant is refused before any logger is
// read; naming its own tenant, or omitting --tenant-id entirely, succeeds.
package integration_test

import (
	"testing"
)

func TestAudit_CLI_TenantConfinement_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	const tenantID = "audit-acme"
	const foreignTenantID = "audit-globex"
	createTenant(t, node, multiProtocols[0], tenantID, "Audit Tenant", "prefix", false)

	certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "audit-auditor",
		[]string{"audit:query", "admin:health"})

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			conn := tenantCLIArgsForProto(node, proto, certPath, keyPath)

			// A foreign tenant_id is refused before any audit logger is read.
			assertCrossTenantIAMForbidden(t, node, proto, conn, "",
				"audit", "query", "--tenant-id", foreignTenantID)

			// Its own tenant_id, and an omitted one (which the server resolves
			// to the caller's own tenant, never every tenant's), both succeed.
			if out, err := runQRDB(t, node.cli, conn, "audit", "query", "--tenant-id", tenantID); err != nil {
				t.Fatalf("[%s] querying its own tenant's audit events: %v\noutput: %s", proto.name, err, out)
			}
			if out, err := runQRDB(t, node.cli, conn, "audit", "query"); err != nil {
				t.Fatalf("[%s] querying with no --tenant-id must default to its own tenant: %v\noutput: %s", proto.name, err, out)
			}
		})
	}
}
