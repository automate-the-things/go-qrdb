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

// tenant_cli_test.go drives the `qrdb tenant` COMMAND TREE (create, list,
// get, update, update-quotas, set-entitlement, delete) through the real
// client CLI binary (cmd/qrdb), against every transport (REST, gRPC, QUIC,
// MCP, Unix) sharing the multi_protocol_helpers_test.go harness. This closes
// the CLI-coverage-audit finding that every one of these subcommands had
// ZERO integration coverage of any kind: `tenant create` was previously
// exercised only single-protocol (https) and only for its --data-root flag
// (tenant_data_root_cli_test.go); list/get/update/update-quotas/
// set-entitlement/delete had no coverage at all.
//
// This file is scoped to the LIFECYCLE command surface and the entitlement
// gate on --isolation-type at create time. Cross-tenant / system-vs-tenant
// data-plane isolation correctness is proven separately in
// tenant_isolation_cli_test.go.
package integration_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantCLIQuotasJSON mirrors the subset of transport.TenantQuotas this file
// asserts on, decoded from `tenant ... --output json`.
type tenantCLIQuotasJSON struct {
	MaxDatabases    int64 `json:"max_databases"`
	MaxKeys         int64 `json:"max_keys"`
	MaxStorageBytes int64 `json:"max_storage_bytes"`
	MaxUsers        int64 `json:"max_users"`
	MaxRoles        int64 `json:"max_roles"`
}

// tenantCLIEntitlementsJSON mirrors the subset of transport.TenantEntitlements
// this file asserts on.
type tenantCLIEntitlementsJSON struct {
	AllowedIsolationModes     []string `json:"allowed_isolation_modes,omitempty"`
	AllowDedicatedRaft        bool     `json:"allow_dedicated_raft,omitempty"`
	AllowVolumeStorage        bool     `json:"allow_volume_storage,omitempty"`
	AllowSystemManagedBarrier bool     `json:"allow_system_managed_barrier,omitempty"`
	AllowedBarrierModes       []string `json:"allowed_barrier_modes,omitempty"`
}

// tenantCLIJSON mirrors transport.TenantInfo, decoded from the unwrapped
// JSON `tenant create|get|update|update-quotas|set-entitlement` print
// (cmd/qrdb/tenant.go's printTenant marshals the bare TenantInfo, not its
// enclosing Create/Get/Update*Response envelope).
type tenantCLIJSON struct {
	ID            string                     `json:"id"`
	Name          string                     `json:"name"`
	IsolationType string                     `json:"isolation_type,omitempty"`
	VolumePool    string                     `json:"volume_pool,omitempty"`
	Quotas        *tenantCLIQuotasJSON       `json:"quotas,omitempty"`
	Entitlements  *tenantCLIEntitlementsJSON `json:"entitlements,omitempty"`
	CreatedAt     time.Time                  `json:"created_at"`
	UpdatedAt     time.Time                  `json:"updated_at"`
}

// tenantListCLIJSON mirrors transport.ListTenantsResponse, the (wrapped)
// shape `tenant list --output json` actually prints.
type tenantListCLIJSON struct {
	Tenants []tenantCLIJSON `json:"tenants"`
}

// tenantAdminCLIJSON mirrors transport.TenantAdminCredential, the admin
// half of `tenant create --output json`'s response envelope.
type tenantAdminCLIJSON struct {
	Username   string `json:"username"`
	CertPEM    string `json:"cert_pem"`
	Thumbprint string `json:"thumbprint"`
}

// tenantCreateCLIJSON mirrors transport.CreateTenantResponse, the (wrapped)
// shape `tenant create --output json` prints: the tenant and its first
// admin, created together as one unit.
type tenantCreateCLIJSON struct {
	Tenant tenantCLIJSON      `json:"tenant"`
	Admin  tenantAdminCLIJSON `json:"admin"`
}

// TestTenant_CLI_Lifecycle_PerProtocol drives the full `qrdb tenant` lifecycle
// -- create, get, list, update, update-quotas, set-entitlement, delete --
// through the CLI binary against every transport sharing one multiProtoNode.
func TestTenant_CLI_Lifecycle_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testTenantLifecycleOverProtocol(t, node, proto)
		})
	}
}

// TestTenant_CLI_DatabaseQuota_PerProtocol sets a tenant's database limit with
// `tenant update-quotas` and goes past it with `database create`, as the
// tenant's own admin: the create past the limit is refused and leaves no
// database, and a drop frees the slot.
func TestTenant_CLI_DatabaseQuota_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			tenantID := fmt.Sprintf("dbq-%s-%d", proto.name, time.Now().UnixNano())
			conn := tenantAdminConn(t, node, proto, tenantID)
			if out, err := runCLIProto(t, node, proto, "tenant", "update-quotas", tenantID, "--max-databases", "1"); err != nil {
				t.Fatalf("tenant update-quotas: %v\noutput: %s", err, out)
			}
			if out, err := runQRDB(t, node.cli, conn, "database", "create", "one", "--backend", "pebble"); err != nil {
				t.Fatalf("database create one: %v\noutput: %s", err, out)
			}
			out, err := runQRDB(t, node.cli, conn, "database", "create", "two", "--backend", "pebble")
			if err == nil || !strings.Contains(strings.ToLower(out+err.Error()), "quota") {
				t.Fatalf("database create past the limit = %v, want a quota refusal\noutput: %s", err, out)
			}
			if out, err := runQRDB(t, node.cli, conn, "database", "info", "two"); err == nil {
				t.Fatalf("the refused database exists: %s", out)
			}
			if out, err := runQRDB(t, node.cli, conn, "database", "drop", "one"); err != nil {
				t.Fatalf("database drop one: %v\noutput: %s", err, out)
			}
			if out, err := runQRDB(t, node.cli, conn, "database", "create", "two", "--backend", "pebble"); err != nil {
				t.Fatalf("database create after the drop: %v\noutput: %s", err, out)
			}
		})
	}
}

// vectorAndMetricPermissions is what a tenant's identity needs to create
// vector namespaces and to write and read time series.
var vectorAndMetricPermissions = append([]string{
	"vector:namespace_create", "vector:namespace_info",
	"timeseries:write", "timeseries:write_batch", "timeseries:write_point", "timeseries:query",
}, dataPlanePermissions...)

// TestTenantVectorAndMetricLimits_CLI sets a tenant's vector_dims and
// ts_metrics limits on every CLI transport and reaches them from two of its
// databases, once in databases that share a shard and once in databases with a
// raft shard of their own: a write or a create past a limit is refused in
// either database and stores nothing, and a dropped database gives its metrics
// back. A dedicated-raft database has no vector service.
func TestTenantVectorAndMetricLimits_CLI(t *testing.T) {
	t.Parallel()
	node := startTenantEntitlementNode(t)
	for _, tc := range []struct{ isolation, backend string }{
		{isolation: "prefix", backend: "pebble"},
		{isolation: "raft", backend: "raft"},
	} {
		for _, proto := range multiProtocols {
			t.Run(tc.isolation+"/"+proto.name, func(t *testing.T) {
				tenantID := fmt.Sprintf("vml-%s-%s-%d", tc.isolation, proto.name, time.Now().UnixNano())
				createTenant(t, node, proto, tenantID, "Vector and Metric Limits", tc.isolation, tc.isolation != "prefix")
				certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "vml-role", vectorAndMetricPermissions)
				cred, ok := lookupTenantAdminCred(tenantID)
				if !ok {
					t.Fatalf("no registered admin credential for tenant %s", tenantID)
				}
				if out, err := runCLIProto(t, node, proto, "tenant", "update-quotas", tenantID,
					"--max-vector-dims", "4", "--max-ts-metrics", "2"); err != nil {
					t.Fatalf("tenant update-quotas: %v\noutput: %s", err, out)
				}

				conn := tenantCLIArgsForProto(node, proto, certPath, keyPath)
				in := func(db string) []string { return append(append([]string{}, conn...), "--database", db) }
				run := func(conn []string, args ...string) string {
					t.Helper()
					// A new raft database elects its leader after the create answers.
					out, err := runQRDBRetryingUnavailable(t, node.cli, conn, args...)
					if err != nil {
						t.Fatalf("qrdb %s: %v\noutput: %s", strings.Join(args, " "), err, out)
					}
					return out
				}
				refused := func(resource string, conn []string, args ...string) {
					t.Helper()
					out, err := runQRDB(t, node.cli, conn, args...)
					if text := strings.ToLower(out); err == nil || !strings.Contains(text, "quota") || !strings.Contains(text, resource) {
						t.Fatalf("qrdb %s = %v, want a quota refusal that names %s\noutput: %s", strings.Join(args, " "), err, resource, out)
					}
				}
				write := func(metric string) []string {
					return []string{"ts", "write", "--metric", metric, "--value", "41.5", "--timestamp", "1000000000"}
				}
				points := func(db, metric string) string {
					t.Helper()
					return run(in(db), "--output", "json", "ts", "query", "--metric", metric, "--start", "1", "--end", "2000000000")
				}

				run(conn, "database", "create", "one", "--backend", tc.backend)
				run(conn, "database", "create", "two", "--backend", tc.backend)

				if tc.backend != "raft" {
					for _, db := range []string{"one", "two"} {
						create := func(ns, dimension string) []string {
							return []string{"vector", "namespace", "create", "--namespace", ns, "--dimension", dimension}
						}
						refused("vector_dims", in(db), create("wide", "5")...)
						if out, err := runQRDB(t, node.cli, in(db), "vector", "namespace", "info", "--namespace", "wide"); err == nil {
							t.Fatalf("the refused namespace exists in %s: %s", db, out)
						}
						run(in(db), create("fits", "4")...)
					}
				}

				run(in("one"), write("cpu")...)
				run(in("two"), write("cpu")...)
				for _, db := range []string{"one", "two"} {
					refused("ts_metrics", in(db), write("disk")...)
					batch := filepath.Join(t.TempDir(), "batch.json")
					if err := os.WriteFile(batch, []byte(`[{"metric":"cpu","value":73.25,"timestamp_ns":1000000001},`+
						`{"metric":"disk","value":73.25,"timestamp_ns":1000000001}]`), 0o600); err != nil {
						t.Fatalf("write the batch file: %v", err)
					}
					refused("ts_metrics", in(db), "ts", "write-batch", "--file", batch)
					if out := points(db, "cpu"); !strings.Contains(out, "41.5") || strings.Contains(out, "73.25") {
						t.Fatalf("cpu in %s after the refused batch = %s, want the first point alone", db, out)
					}
					if out := points(db, "disk"); strings.Contains(out, "41.5") || strings.Contains(out, "73.25") {
						t.Fatalf("the refused metric has points in %s: %s", db, out)
					}
					run(in(db), write("cpu")...)
				}

				adminConn := tenantCLIArgsForProto(node, proto, cred.certPath, cred.keyPath)
				run(adminConn, "database", "drop", "two")
				run(in("one"), write("disk")...)
				refused("ts_metrics", in("one"), write("net")...)
			})
		}
	}
}

// TestTenantQuotas_CLI_ZeroIsNone gives `tenant update-quotas` 0, -1 and no
// value for the database limit over every transport: 0 refuses the tenant's
// first database, -1 is unlimited, and a limit that is not given is absent
// from the record and the default again.
func TestTenantQuotas_CLI_ZeroIsNone(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			tenantID := fmt.Sprintf("zero-%s-%d", proto.name, time.Now().UnixNano())
			conn := tenantAdminConn(t, node, proto, tenantID)
			update := func(flags ...string) map[string]any {
				t.Helper()
				out, err := runCLIProto(t, node, proto, append([]string{"--output", "json", "tenant", "update-quotas", tenantID}, flags...)...)
				if err != nil {
					t.Fatalf("tenant update-quotas %v: %v\noutput: %s", flags, err, out)
				}
				var got struct {
					Quotas map[string]any `json:"quotas"`
				}
				if err := json.Unmarshal([]byte(out), &got); err != nil {
					t.Fatalf("decode update-quotas %v: %v\nraw: %s", flags, err, out)
				}
				return got.Quotas
			}
			create := func(name string) (string, error) {
				return runQRDB(t, node.cli, conn, "database", "create", name, "--backend", "pebble")
			}

			if got := update("--max-databases", "0"); got["max_databases"] != float64(0) {
				t.Fatalf("max_databases = %v after 0", got["max_databases"])
			}
			if out, err := create("first"); err == nil || !strings.Contains(strings.ToLower(out+err.Error()), "quota") {
				t.Fatalf("the first database at limit 0 = %v, want a quota refusal\noutput: %s", err, out)
			}

			if got := update("--max-databases", "-1"); got["max_databases"] != float64(-1) {
				t.Fatalf("max_databases = %v after -1", got["max_databases"])
			}
			if out, err := create("first"); err != nil {
				t.Fatalf("database create at limit -1: %v\noutput: %s", err, out)
			}

			got := update("--max-users", "9")
			if v, ok := got["max_databases"]; ok || got["max_users"] != float64(9) {
				t.Fatalf("quotas = %v, want max_users 9 and no max_databases (got %v)", got, v)
			}
			if out, err := create("second"); err != nil {
				t.Fatalf("database create at the default limit: %v\noutput: %s", err, out)
			}
		})
	}
}

// TestTenant_CLI_UserAndRoleQuota_PerProtocol sets a tenant's user and role
// limits with `tenant update-quotas` and goes past both as the tenant's own
// admin, whose account takes the one user slot.
func TestTenant_CLI_UserAndRoleQuota_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)
	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			tenantID := fmt.Sprintf("urq-%s-%d", proto.name, time.Now().UnixNano())
			conn := tenantAdminConn(t, node, proto, tenantID)
			if out, err := runCLIProto(t, node, proto, "tenant", "update-quotas", tenantID, "--max-users", "1", "--max-roles", "1"); err != nil {
				t.Fatalf("tenant update-quotas: %v\noutput: %s", err, out)
			}
			refused := func(args ...string) {
				t.Helper()
				out, err := runQRDB(t, node.cli, conn, args...)
				if err == nil || !strings.Contains(strings.ToLower(out+err.Error()), "quota") {
					t.Fatalf("%v past the limit = %v, want a quota refusal\noutput: %s", args, err, out)
				}
			}
			refused("users", "create", "--username", "over-"+tenantID, "--without-email-login-key")
			runRoleCLI(t, node, proto, conn, "create", "--name", "one-"+tenantID, "--permissions", "users:read")
			refused("roles", "create", "--name", "two-"+tenantID, "--permissions", "users:read")
			if names := roleNamesIn(t, node, proto, conn, tenantID); stringSliceContains(names, "two-"+tenantID) {
				t.Fatalf("[%s] the refused role exists: %v", proto.name, names)
			}
		})
	}
}

// testTenantLifecycleOverProtocol exercises the full tenant lifecycle
// command tree against a single protocol, using a tenant ID namespaced by
// protocol name so the five protocol subtests -- which share one node and
// therefore one tenant-metadata keyspace -- never collide.
func testTenantLifecycleOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	tenantID := fmt.Sprintf("tlc-%s-%d", proto.name, time.Now().UnixNano())

	// --- create ("prefix" isolation: always permitted, no volume pool
	// or special entitlement needed) --------------------------------------
	adminArgs := adminCSRArgsForTenant(t, node, proto, tenantID+"-admin")
	out, err := runCLIProto(t, node, proto, append([]string{"--output", "json", "tenant", "create",
		"--id", tenantID,
		"--name", "Lifecycle Tenant",
		"--isolation-type", "prefix",
	}, adminArgs...)...)
	if err != nil {
		t.Fatalf("[%s] tenant create: %v\noutput: %s", proto.name, err, out)
	}
	var createResp tenantCreateCLIJSON
	if jerr := json.Unmarshal([]byte(out), &createResp); jerr != nil {
		t.Fatalf("[%s] decode tenant create JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	created := createResp.Tenant
	if created.ID != tenantID || created.Name != "Lifecycle Tenant" || created.IsolationType != "prefix" {
		t.Fatalf("[%s] tenant create result = %+v, want id=%s name=%q isolation=prefix", proto.name, created, tenantID, "Lifecycle Tenant")
	}

	// --- get ---------------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "tenant", "get", tenantID)
	if err != nil {
		t.Fatalf("[%s] tenant get: %v\noutput: %s", proto.name, err, out)
	}
	var got tenantCLIJSON
	if jerr := json.Unmarshal([]byte(out), &got); jerr != nil {
		t.Fatalf("[%s] decode tenant get JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if got.ID != tenantID || got.Name != "Lifecycle Tenant" {
		t.Fatalf("[%s] tenant get = %+v, want id=%s name=%q", proto.name, got, tenantID, "Lifecycle Tenant")
	}

	// --- list ----------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "tenant", "list")
	if err != nil {
		t.Fatalf("[%s] tenant list: %v\noutput: %s", proto.name, err, out)
	}
	var listed tenantListCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode tenant list JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if !tenantListContainsID(listed.Tenants, tenantID) {
		t.Fatalf("[%s] tenant list does not contain %s: %+v", proto.name, tenantID, listed.Tenants)
	}

	// --- update (name only; isolation-type held at its current value so
	// this never attempts the unsupported prefix->barrier/volume/raft
	// transition -- UpdateTenant only patches metadata, it performs none of
	// CreateTenant's barrier/volume-pool provisioning side effects) -------
	out, err = runCLIProto(t, node, proto, "--output", "json", "tenant", "update", tenantID,
		"--name", "Renamed Tenant",
		"--isolation-type", "prefix",
	)
	if err != nil {
		t.Fatalf("[%s] tenant update: %v\noutput: %s", proto.name, err, out)
	}
	var updated tenantCLIJSON
	if jerr := json.Unmarshal([]byte(out), &updated); jerr != nil {
		t.Fatalf("[%s] decode tenant update JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if updated.Name != "Renamed Tenant" || updated.IsolationType != "prefix" {
		t.Fatalf("[%s] tenant update = %+v, want name=%q isolation=prefix", proto.name, updated, "Renamed Tenant")
	}

	// --- update-quotas -------------------------------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "tenant", "update-quotas", tenantID,
		"--max-databases", "5",
		"--max-keys", "1000",
		"--max-storage-bytes", "1048576",
		"--max-users", "3",
		"--max-roles", "3",
		"--system-barrier-quota", "-1",
	)
	if err != nil {
		t.Fatalf("[%s] tenant update-quotas: %v\noutput: %s", proto.name, err, out)
	}
	var quotaUpdated tenantCLIJSON
	if jerr := json.Unmarshal([]byte(out), &quotaUpdated); jerr != nil {
		t.Fatalf("[%s] decode tenant update-quotas JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if quotaUpdated.Quotas == nil ||
		quotaUpdated.Quotas.MaxDatabases != 5 ||
		quotaUpdated.Quotas.MaxKeys != 1000 ||
		quotaUpdated.Quotas.MaxStorageBytes != 1048576 ||
		quotaUpdated.Quotas.MaxUsers != 3 ||
		quotaUpdated.Quotas.MaxRoles != 3 {
		t.Fatalf("[%s] tenant update-quotas result quotas = %+v, want {5 1000 1048576 3 3}", proto.name, quotaUpdated.Quotas)
	}

	// --- set-entitlement -------------------------------------------------
	out, err = runCLIProto(t, node, proto, "--output", "json", "tenant", "set-entitlement", tenantID,
		"--isolation-modes", "prefix,barrier",
		"--allow-dedicated-raft",
		"--allow-volume-storage",
		"--allow-system-managed-barrier",
		"--allowed-barrier-modes", "none,passphrase",
	)
	if err != nil {
		t.Fatalf("[%s] tenant set-entitlement: %v\noutput: %s", proto.name, err, out)
	}
	var entUpdated tenantCLIJSON
	if jerr := json.Unmarshal([]byte(out), &entUpdated); jerr != nil {
		t.Fatalf("[%s] decode tenant set-entitlement JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if entUpdated.Entitlements == nil ||
		!stringSliceEqualUnordered(entUpdated.Entitlements.AllowedIsolationModes, []string{"prefix", "barrier"}) ||
		!entUpdated.Entitlements.AllowDedicatedRaft ||
		!entUpdated.Entitlements.AllowVolumeStorage ||
		!entUpdated.Entitlements.AllowSystemManagedBarrier ||
		!stringSliceEqualUnordered(entUpdated.Entitlements.AllowedBarrierModes, []string{"none", "passphrase"}) {
		t.Fatalf("[%s] tenant set-entitlement result entitlements = %+v", proto.name, entUpdated.Entitlements)
	}

	// --- delete ----------------------------------------------------------
	out, err = runCLIProto(t, node, proto, "tenant", "delete", tenantID)
	if err != nil {
		t.Fatalf("[%s] tenant delete: %v\noutput: %s", proto.name, err, out)
	}
	if !strings.Contains(out, "OK") {
		t.Fatalf("[%s] tenant delete: expected OK, got: %s", proto.name, out)
	}

	// --- get-after-delete: the tenant must be genuinely gone -------------
	out, err = runCLIProto(t, node, proto, "tenant", "get", tenantID)
	if err == nil {
		t.Fatalf("[%s] tenant get after delete should fail, got: %s", proto.name, out)
	}
	if !strings.Contains(strings.ToLower(out), "not found") {
		t.Fatalf("[%s] tenant get after delete: expected an error mentioning 'not found', got: %s", proto.name, out)
	}
}

// TestTenant_CLI_IsolationTypeGating_PerProtocol drives `tenant create
// --isolation-type` through every value (prefix, barrier, volume, raft) and
// the --barrier-auto-unseal flag, against every transport, on a node with NO
// tenant.default_entitlements configured and NO volume pool (matching
// startMultiProtocolNode's plain config). This proves the entitlement/
// infrastructure gates dispatch identically on every transport: prefix
// isolation is always permitted; every DEDICATED isolation mode (barrier,
// volume, raft) fails on a plain node, each for the specific reason the
// product actually enforces (verified empirically against a live server,
// not assumed from doc comments alone -- see the per-case notes below).
// TestTenant_CLI_IsolationTypeSuccess_PerProtocol proves the corresponding
// SUCCESS path on a node provisioned with a volume pool and permissive
// entitlements.
func TestTenant_CLI_IsolationTypeGating_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testTenantIsolationTypeGatingOverProtocol(t, node, proto)
		})
	}
}

func testTenantIsolationTypeGatingOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	base := fmt.Sprintf("tig-%s-%d", proto.name, time.Now().UnixNano())

	// prefix: always permitted (the default entitlement).
	prefixID := base + "-prefix"
	prefixAdminArgs := adminCSRArgsForTenant(t, node, proto, prefixID+"-admin")
	out, err := runCLIProto(t, node, proto, append([]string{"--output", "json", "tenant", "create",
		"--id", prefixID, "--name", "Prefix Tenant", "--isolation-type", "prefix"}, prefixAdminArgs...)...)
	if err != nil {
		t.Fatalf("[%s] tenant create (prefix) should succeed on any node, got: %v\noutput: %s", proto.name, err, out)
	}

	// barrier, self-managed (no --barrier-auto-unseal): denied -- NOT for an
	// entitlement reason (registerDedicatedBarrier's self-managed path is
	// indeed entitlement-free, matching the doc comment on
	// pkg/tenant/service.go's IsolationBarrier case), but because
	// registerDedicatedBarrier always calls the registry's pooled
	// constructor (RegisterBarrierTenant)
	// regardless of key-management mode, and this plain node has no
	// storage.volume_pools configured. Verified empirically against a live
	// server (pkg/seal/errors.go ErrPoolNotConfigured): every DEDICATED
	// isolation mode -- barrier included, not just volume/raft -- requires a
	// configured volume pool at the infrastructure level.
	barrierID := base + "-barrier"
	barrierAdminArgs, _ := adminBYOCArgsForTenant(t, barrierID, barrierID+"-admin")
	out, err = runCLIProto(t, node, proto, append([]string{"tenant", "create",
		"--id", barrierID, "--name", "Barrier Tenant", "--isolation-type", "barrier"}, barrierAdminArgs...)...)
	if err == nil {
		t.Fatalf("[%s] tenant create (barrier, self-managed) should be denied without a configured volume pool, got: %s", proto.name, out)
	}
	if !strings.Contains(strings.ToLower(out), "pool") {
		t.Fatalf("[%s] tenant create (barrier) error should mention the missing volume pool, got: %s", proto.name, out)
	}

	// barrier + --barrier-auto-unseal: denied. This node carries no
	// tenant.default_entitlements config, so AllowSystemManagedBarrier
	// defaults to false (quota.DefaultEntitlements) and CreateTenant's
	// auto-unseal gate (quota.FeatureSystemManagedBarrier) rejects it.
	autoID := base + "-barrier-auto"
	autoAdminArgs := adminCSRArgsForTenant(t, node, proto, autoID+"-admin")
	out, err = runCLIProto(t, node, proto, append([]string{"tenant", "create",
		"--id", autoID, "--name", "Auto Barrier Tenant", "--isolation-type", "barrier", "--barrier-auto-unseal"}, autoAdminArgs...)...)
	if err == nil {
		t.Fatalf("[%s] tenant create (barrier, auto-unseal) should be denied by entitlement, got: %s", proto.name, out)
	}
	if !strings.Contains(strings.ToLower(out), "entitle") {
		t.Fatalf("[%s] tenant create (barrier, auto-unseal) error should mention entitlement, got: %s", proto.name, out)
	}

	// volume: denied -- AllowedIsolationModes defaults to [prefix] only,
	// and this node has no configured volume pool either.
	volumeID := base + "-volume"
	volumeAdminArgs, _ := adminBYOCArgsForTenant(t, volumeID, volumeID+"-admin")
	out, err = runCLIProto(t, node, proto, append([]string{"tenant", "create",
		"--id", volumeID, "--name", "Volume Tenant", "--isolation-type", "volume"}, volumeAdminArgs...)...)
	if err == nil {
		t.Fatalf("[%s] tenant create (volume) should be denied without a configured volume pool/entitlement, got: %s", proto.name, out)
	}
	if !strings.Contains(strings.ToLower(out), "entitle") {
		t.Fatalf("[%s] tenant create (volume) error should mention entitlement, got: %s", proto.name, out)
	}

	// raft: denied -- same AllowedIsolationModes gate as volume.
	raftID := base + "-raft"
	raftAdminArgs, _ := adminBYOCArgsForTenant(t, raftID, raftID+"-admin")
	out, err = runCLIProto(t, node, proto, append([]string{"tenant", "create",
		"--id", raftID, "--name", "Raft Tenant", "--isolation-type", "raft"}, raftAdminArgs...)...)
	if err == nil {
		t.Fatalf("[%s] tenant create (raft) should be denied without a configured volume pool/entitlement, got: %s", proto.name, out)
	}
	if !strings.Contains(strings.ToLower(out), "entitle") {
		t.Fatalf("[%s] tenant create (raft) error should mention entitlement, got: %s", proto.name, out)
	}
}

// TestTenant_CLI_TrustDomainRefusal_PerProtocol drives `tenant create` over
// every CLI transport with an ID that is not a SPIFFE trust domain (SPIFFE-ID
// §2.1 admits no uppercase) and with the cluster's own trust domain. A tenant
// ID is the trust domain of every SPIFFE ID minted into it, so each is refused
// as invalid input on every transport alike, and neither tenant exists after.
func TestTenant_CLI_TrustDomainRefusal_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testTenantTrustDomainRefusalOverProtocol(t, node, proto)
		})
	}
}

func testTenantTrustDomainRefusalOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	cases := []struct {
		name string
		id   string
		want string
	}{
		{"not a trust domain", fmt.Sprintf("TD-%s-%d", proto.name, time.Now().UnixNano()), "cannot be a spiffe trust domain"},
		// startMultiProtocolNode runs with the default --cluster-trust-domain.
		{"the cluster trust domain", "qrdb.cluster", "names the cluster trust domain"},
	}
	for _, tc := range cases {
		adminArgs := adminCSRArgsForTenant(t, node, proto, "td-admin")
		out, err := runCLIProto(t, node, proto, append([]string{"tenant", "create",
			"--id", tc.id, "--name", "Trust Domain Tenant"}, adminArgs...)...)
		if err == nil {
			t.Fatalf("[%s] tenant create %q (%s) should be refused, got: %s", proto.name, tc.id, tc.name, out)
		}
		if !strings.Contains(strings.ToLower(out), tc.want) {
			t.Fatalf("[%s] tenant create %q (%s) error should say %q, got: %s", proto.name, tc.id, tc.name, tc.want, out)
		}
	}

	out, err := runCLIProto(t, node, proto, "--output", "json", "tenant", "list")
	if err != nil {
		t.Fatalf("[%s] tenant list: %v\noutput: %s", proto.name, err, out)
	}
	var listed tenantListCLIJSON
	if jerr := json.Unmarshal([]byte(out), &listed); jerr != nil {
		t.Fatalf("[%s] decode tenant list JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	for _, tc := range cases {
		if tenantListContainsID(listed.Tenants, tc.id) {
			t.Fatalf("[%s] refused tenant %q is listed: %+v", proto.name, tc.id, listed.Tenants)
		}
	}
}

// writeTenantEntitlementConfig writes a daemon YAML config with the seal
// barrier enabled (passphrase strategy), a single-path volume pool, and
// permissive tenant.default_entitlements so every isolation type
// (prefix/barrier/volume/raft) and the --barrier-auto-unseal opt-in are
// actually createable on one node. registerDedicatedBarrier
// (pkg/tenant/service.go) always calls the barrier registry's *Pooled*
// constructor regardless of isolation type or key-management mode, so EVERY
// dedicated isolation mode needs a configured volume pool, not just
// volume/raft -- see TestTenant_CLI_IsolationTypeGating_PerProtocol's
// barrier-denial case for the empirical proof on a pool-less node. Each of
// tenantKeys ("key: value") is added to the tenant: section.
func writeTenantEntitlementConfig(t *testing.T, volumePoolDir string, tenantKeys ...string) string {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "qrdbd.yaml")
	yaml := tenantEntitlementYAML("passphrase", volumePoolDir)
	// tenant: is the YAML's last section, so each key continues it.
	for _, key := range tenantKeys {
		yaml += "  " + key + "\n"
	}
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatalf("writeTenantEntitlementConfig: %v", err)
	}
	return cfgPath
}

// tenantEntitlementYAML is the qrdbd configuration body
// writeTenantEntitlementConfig writes, under the given system seal strategy:
// one "default" volume pool at volumePoolDir and default entitlements and
// quotas that admit every isolation mode. A caller that needs more keys
// (startSelfIssuedCAMultiProtocolCluster's peer_admin_urls) appends them.
func tenantEntitlementYAML(sealStrategy, volumePoolDir string) string {
	return fmt.Sprintf(`seal:
  enabled: true
  strategy: %s
storage:
  volume_pools:
    - name: default
      path: %s
tenant:
  default_entitlements:
    allowed_isolation_modes:
      - prefix
      - barrier
      - volume
      - raft
    allow_volume_storage: true
    allow_dedicated_raft: true
    allow_dedicated_wal: true
    allow_system_managed_barrier: true
    allowed_volume_pools:
      - default
  default_quotas:
    max_databases: -1
    max_raft_groups: -1
    max_replicas_per_group: -1
    max_total_replicas: -1
    max_dedicated_wal_groups: -1
`, sealStrategy, volumePoolDir)
}

// startTenantEntitlementNode boots a single-node qrdbd exactly like
// startMultiProtocolNode (every transport enabled, TLS, auth, a
// passphrase-strategy system barrier already initialized and unsealed) but
// using writeTenantEntitlementConfig's volume-pool + permissive-entitlement
// config instead of the shared harness's plain config, so every
// --isolation-type value is actually createable. It returns a
// *multiProtoNode so it drops directly into the same
// runCLIProto/cliArgsFor/serverURLFor helpers as the shared harness.
// tenantKeys go to writeTenantEntitlementConfig.
func startTenantEntitlementNode(t *testing.T, tenantKeys ...string) *multiProtoNode {
	t.Helper()

	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()
	volumePoolDir := t.TempDir()
	cfgPath := writeTenantEntitlementConfig(t, volumePoolDir, tenantKeys...)

	// Unix socket paths are limited to ~108 bytes by the kernel and
	// t.TempDir() can exceed that, so place the socket under a short,
	// unique /tmp path (matches startMultiProtocolNode's identical
	// rationale).
	sockDir, err := os.MkdirTemp("", "qrdb-tent-")
	if err != nil {
		t.Fatalf("startTenantEntitlementNode: socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	unixSocket := filepath.Join(sockDir, "qrdbd.sock")

	raftPorts := allocatePorts(t, 1)
	quicPorts := allocatePorts(t, 1)
	tcpPorts := allocateTCPPorts(t, 3) // admin (REST), grpc, mcp

	restPort := tcpPorts[0]
	grpcPort := tcpPorts[1]
	mcpPort := tcpPorts[2]
	quicPort := quicPorts[0]

	const passphrase = "tenant-entitlement-harness-passphrase"

	args := []string{
		"start",
		"--config", cfgPath,
		"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[0]),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[0]),
		"--data-dir", dataDir,
		"--sm", "mvcc",
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", raftPorts[0]),
		"--shard-id", "1",
		"--replica-id", "1",
		"--admin-port", fmt.Sprintf("%d", restPort),
		"--grpc-port", fmt.Sprintf("%d", grpcPort),
		"--auth-enabled",
		"--enable-rest",
		"--enable-grpc",
		"--enable-quic", "--quic-port", fmt.Sprintf("%d", quicPort),
		"--enable-mcp", "--mcp-port", fmt.Sprintf("%d", mcpPort),
		"--enable-unix", "--unix-socket-path", unixSocket,
	}
	args = append(args, ca.tlsFlags(t)...)

	proc := startNode(t, bin, args, "[tenant-entitlement] ")

	waitForBarrierStatusReachable(t, ca, restPort, 90*time.Second)
	initAndUnsealBarrier(t, ca, restPort, passphrase)

	waitForHealthy(t, dataDir, 60*time.Second)
	waitForAdmin(t, ca.Pool, restPort, 90*time.Second)
	waitForLeaderViaAdmin(t, ca, []int{restPort}, 60*time.Second)

	clientCert, clientKey := ca.boundAdminCert(t, dataDir)

	n := &multiProtoNode{
		cli:        cli,
		ca:         ca,
		dataDir:    dataDir,
		clientCert: clientCert,
		clientKey:  clientKey,
		unixSocket: unixSocket,
		restPort:   restPort,
		grpcPort:   grpcPort,
		mcpPort:    mcpPort,
		quicPort:   quicPort,
		passphrase: passphrase,
		bin:        bin,
		startArgs:  args,
		proc:       proc,
	}

	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}

	// The replicated catalog has no pool until an explicit API call creates
	// one (docs/volume-pools/architecture.md D2), and registerDedicatedBarrier
	// always resolves through the pooled registration path regardless of
	// isolation type (see this function's own doc comment), so register the
	// node's configured "default" pool before any caller places a tenant on
	// it.
	createVolumePoolCLI(t, cli, n.cliArgsFor(multiProtocols[0]), "default")

	return n
}

// TestTenant_CLI_IsolationTypeSuccess_PerProtocol drives `tenant create
// --isolation-type` through every DEDICATED mode (barrier, volume, raft)
// PLUS the --barrier-auto-unseal opt-in, against every transport, on a node
// provisioned with a volume pool and permissive tenant.default_entitlements
// (startTenantEntitlementNode). This is the SUCCESS-path complement to
// TestTenant_CLI_IsolationTypeGating_PerProtocol's denial proofs, and
// together the two tests exhaustively cover --isolation-type's full value
// set (prefix/barrier/volume/raft) x --barrier-auto-unseal x all 5
// protocols x both the permit and deny outcomes.
func TestTenant_CLI_IsolationTypeSuccess_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startTenantEntitlementNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testTenantIsolationTypeSuccessOverProtocol(t, node, proto)
		})
	}
}

func testTenantIsolationTypeSuccessOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	base := fmt.Sprintf("tis-%s-%d", proto.name, time.Now().UnixNano())

	cases := []struct {
		isolationType string
		autoUnseal    bool
	}{
		{isolationType: "barrier", autoUnseal: false},
		{isolationType: "barrier", autoUnseal: true},
		{isolationType: "volume", autoUnseal: false},
		{isolationType: "volume", autoUnseal: true},
		{isolationType: "raft", autoUnseal: false},
		{isolationType: "raft", autoUnseal: true},
	}

	for _, tc := range cases {
		id := fmt.Sprintf("%s-%s-auto%v", base, tc.isolationType, tc.autoUnseal)
		if tc.isolationType == "raft" {
			waitForNodeRaftTenantFeatures(t, node)
		}

		// A system-managed tenant's CA serves from create and signs the
		// admin's CSR. A self-managed one is sealed at create, and this node
		// serves bring-your-own TLS, so it has no cluster CA to sign in its
		// place: the CSR is refused before the tenant exists, as at first
		// boot, the id stays free, and the admin brings its own certificate.
		adminArgs := adminCSRArgsForTenant(t, node, proto, id+"-admin")
		if !tc.autoUnseal {
			refused := append([]string{"tenant", "create", "--id", id, "--name", "Entitled Tenant", "--isolation-type", tc.isolationType}, adminArgs...)
			out, err := runCLIProto(t, node, proto, refused...)
			if err == nil || !strings.Contains(out, "--admin-cert") {
				t.Fatalf("[%s] tenant create (isolation=%s, self-managed) with a CSR on a node without a cluster CA: err=%v, want a refusal naming --admin-cert\noutput: %s",
					proto.name, tc.isolationType, err, out)
			}
			if out, err := runCLIProto(t, node, proto, "tenant", "get", id); err == nil {
				t.Fatalf("[%s] a refused tenant create (isolation=%s) left tenant %s behind: %s", proto.name, tc.isolationType, id, out)
			}
			adminArgs, _ = adminBYOCArgsForTenant(t, id, id+"-admin")
		}
		args := []string{"--output", "json", "tenant", "create",
			"--id", id, "--name", "Entitled Tenant", "--isolation-type", tc.isolationType}
		if tc.autoUnseal {
			args = append(args, "--barrier-auto-unseal")
		}
		args = append(args, adminArgs...)
		out, err := runCLIProto(t, node, proto, args...)
		if err != nil {
			t.Fatalf("[%s] tenant create (isolation=%s auto-unseal=%v) should succeed with a configured volume pool and entitlements, got: %v\noutput: %s",
				proto.name, tc.isolationType, tc.autoUnseal, err, out)
		}
		var createResp tenantCreateCLIJSON
		if jerr := json.Unmarshal([]byte(out), &createResp); jerr != nil {
			t.Fatalf("[%s] decode tenant create (isolation=%s) JSON: %v\noutput: %s", proto.name, tc.isolationType, jerr, out)
		}
		created := createResp.Tenant
		if created.IsolationType != tc.isolationType {
			t.Fatalf("[%s] tenant create (isolation=%s) IsolationType = %q, want %s", proto.name, tc.isolationType, created.IsolationType, tc.isolationType)
		}
		// Every isolation type here has a dedicated directory, and the
		// response names its pool: a barrier tenant's is the one the
		// registry placed its barrier on, which its tombstone keeps so a
		// node that missed an undo can still find the directory.
		if created.VolumePool == "" {
			t.Fatalf("[%s] tenant create (isolation=%s) VolumePool is empty, want a named pool", proto.name, tc.isolationType)
		}
	}
}

// tenantListContainsID reports whether tenants contains an entry with the
// given ID.
func tenantListContainsID(tenants []tenantCLIJSON, id string) bool {
	for _, tn := range tenants {
		if tn.ID == id {
			return true
		}
	}
	return false
}

// stringSliceEqualUnordered reports whether a and b contain the same
// elements irrespective of order (the server is not contractually obligated
// to preserve the caller's --isolation-modes / --allowed-barrier-modes
// ordering).
func stringSliceEqualUnordered(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[string]int, len(a))
	for _, s := range a {
		counts[s]++
	}
	for _, s := range b {
		counts[s]--
	}
	for _, c := range counts {
		if c != 0 {
			return false
		}
	}
	return true
}

// tenantDescriptiveCLIJSON is the slice of `tenant get --output json` the
// descriptive-fields test asserts on.
type tenantDescriptiveCLIJSON struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// TestTenant_CLI_DescriptiveFields_PerProtocol drives `qrdb tenant update
// --description/--metadata/--clear-metadata` then `qrdb tenant get` against a
// real qrdbd over every transport: the fields round-trip, an update that names
// neither leaves them, the clear flags clear them, and an over-limit value is
// refused with nothing stored.
func TestTenant_CLI_DescriptiveFields_PerProtocol(t *testing.T) {
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			testTenantDescriptiveFieldsOverProtocol(t, node, proto)
		})
	}
}

func testTenantDescriptiveFieldsOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	tenantID := fmt.Sprintf("tdf-%s-%d", proto.name, time.Now().UnixNano())
	adminArgs := adminCSRArgsForTenant(t, node, proto, tenantID+"-admin")
	if out, err := runCLIProto(t, node, proto, append([]string{"--output", "json", "tenant", "create",
		"--id", tenantID, "--name", "Descriptive Tenant", "--isolation-type", "prefix",
	}, adminArgs...)...); err != nil {
		t.Fatalf("[%s] tenant create: %v\noutput: %s", proto.name, err, out)
	}

	get := func() tenantDescriptiveCLIJSON {
		t.Helper()
		out, err := runCLIProto(t, node, proto, "--output", "json", "tenant", "get", tenantID)
		if err != nil {
			t.Fatalf("[%s] tenant get: %v\noutput: %s", proto.name, err, out)
		}
		var got tenantDescriptiveCLIJSON
		if jerr := json.Unmarshal([]byte(out), &got); jerr != nil {
			t.Fatalf("[%s] decode tenant get JSON: %v\noutput: %s", proto.name, jerr, out)
		}
		return got
	}
	update := func(args ...string) (string, error) {
		return runCLIProto(t, node, proto, append([]string{"--output", "json", "tenant", "update", tenantID}, args...)...)
	}

	// --- set both ---------------------------------------------------------
	const desc = "Acme production"
	want := map[string]string{"env": "prod", "team": "storage"}
	if out, err := update("--description", desc, "--metadata", "env=prod", "--metadata", "team=storage"); err != nil {
		t.Fatalf("[%s] tenant update: %v\noutput: %s", proto.name, err, out)
	}
	if got := get(); got.Description != desc || !maps.Equal(got.Metadata, want) {
		t.Fatalf("[%s] tenant get = %q, %v; want %q, %v", proto.name, got.Description, got.Metadata, desc, want)
	}

	// --- neither flag: both unchanged ------------------------------------
	if out, err := update("--name", "Renamed Tenant"); err != nil {
		t.Fatalf("[%s] tenant update --name: %v\noutput: %s", proto.name, err, out)
	}
	if got := get(); got.Name != "Renamed Tenant" || got.Description != desc || !maps.Equal(got.Metadata, want) {
		t.Fatalf("[%s] rename changed descriptive fields: %+v", proto.name, got)
	}

	// --- over limit or off the key grammar: refused, nothing stored -----
	for _, bad := range []string{
		"k=" + strings.Repeat("v", tenant.MaxMetadataValueBytes+1),
		strings.Repeat("k", tenant.MaxMetadataKeyBytes+1) + "=v",
		"Env=prod",
		"acme.io/env=prod",
	} {
		out, err := update("--metadata", bad)
		if err == nil {
			t.Fatalf("[%s] metadata %.40q accepted: %s", proto.name, bad, out)
		}
		if !strings.Contains(strings.ToLower(out), "invalid") {
			t.Fatalf("[%s] metadata %.40q: want an invalid-argument error, got: %s", proto.name, bad, out)
		}
		if got := get(); !maps.Equal(got.Metadata, want) {
			t.Fatalf("[%s] refused update changed metadata: %v", proto.name, got.Metadata)
		}
	}

	// --- clear both ------------------------------------------------------
	if out, err := update("--description", "", "--clear-metadata"); err != nil {
		t.Fatalf("[%s] tenant update --clear-metadata: %v\noutput: %s", proto.name, err, out)
	}
	if got := get(); got.Description != "" || len(got.Metadata) != 0 {
		t.Fatalf("[%s] cleared tenant = %q, %v; want both empty", proto.name, got.Description, got.Metadata)
	}

	if out, err := runCLIProto(t, node, proto, "tenant", "delete", tenantID); err != nil {
		t.Fatalf("[%s] tenant delete: %v\noutput: %s", proto.name, err, out)
	}
}

// TestTenant_CLI_DescriptiveFieldsConfined_PerProtocol drives `qrdb tenant
// get` and `qrdb tenant update --description/--metadata` as a tenant identity
// holding tenants:read and tenants:update, the tenant Admin's grants on its
// own record, over every transport: it reads and sets its own tenant's
// descriptive fields, and is refused another tenant's, whose record the
// refused update leaves untouched.
func TestTenant_CLI_DescriptiveFieldsConfined_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	const tenantID = "tdc-acme"
	const foreignTenantID = "tdc-globex"
	const foreignDesc = "Globex production"
	createTenant(t, node, multiProtocols[0], tenantID, "Descriptive Confined Tenant", "prefix", false)
	createTenant(t, node, multiProtocols[0], foreignTenantID, "Foreign Descriptive Tenant", "prefix", false)
	if out, err := runCLIProto(t, node, multiProtocols[0], "tenant", "update", foreignTenantID,
		"--description", foreignDesc, "--metadata", "owner=globex"); err != nil {
		t.Fatalf("seeding the foreign tenant's descriptive fields: %v\noutput: %s", err, out)
	}

	certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "tdc-admin",
		[]string{"tenants:read", "tenants:update"})

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			conn := tenantCLIArgsForProto(node, proto, certPath, keyPath)

			assertCrossTenantIAMForbidden(t, node, proto, conn, foreignDesc,
				"--output", "json", "tenant", "get", foreignTenantID)
			assertCrossTenantIAMForbidden(t, node, proto, conn, "",
				"tenant", "update", foreignTenantID, "--description", "taken over", "--metadata", "owner=acme")

			out, err := runCLIProto(t, node, proto, "--output", "json", "tenant", "get", foreignTenantID)
			if err != nil {
				t.Fatalf("[%s] operator tenant get %s: %v\noutput: %s", proto.name, foreignTenantID, err, out)
			}
			var foreign tenantDescriptiveCLIJSON
			if jerr := json.Unmarshal([]byte(out), &foreign); jerr != nil {
				t.Fatalf("[%s] decode tenant get JSON: %v\noutput: %s", proto.name, jerr, out)
			}
			if foreign.Description != foreignDesc || !maps.Equal(foreign.Metadata, map[string]string{"owner": "globex"}) {
				t.Fatalf("[%s] refused update changed the foreign tenant: %q, %v", proto.name, foreign.Description, foreign.Metadata)
			}

			// Its own tenant, by contrast, is read and written.
			ownDesc := "Acme over " + proto.name
			if out, err := runQRDB(t, node.cli, conn, "tenant", "update", tenantID,
				"--description", ownDesc, "--metadata", "env=prod"); err != nil {
				t.Fatalf("[%s] updating its own tenant: %v\noutput: %s", proto.name, err, out)
			}
			out, err = runQRDB(t, node.cli, conn, "--output", "json", "tenant", "get", tenantID)
			if err != nil {
				t.Fatalf("[%s] reading its own tenant: %v\noutput: %s", proto.name, err, out)
			}
			var own tenantDescriptiveCLIJSON
			if jerr := json.Unmarshal([]byte(out), &own); jerr != nil {
				t.Fatalf("[%s] decode own tenant get JSON: %v\noutput: %s", proto.name, jerr, out)
			}
			if own.Description != ownDesc || !maps.Equal(own.Metadata, map[string]string{"env": "prod"}) {
				t.Fatalf("[%s] own tenant = %q, %v; want %q, env=prod", proto.name, own.Description, own.Metadata, ownDesc)
			}
		})
	}
}
