//go:build integration

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package integration_test

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// objstoreIsolationTenantYAML gives the multi-protocol node a volume pool and
// lets a tenant take volume isolation.
func objstoreIsolationTenantYAML(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf(`storage:
  volume_pools:
    - name: default
      path: %s
tenant:
  default_entitlements:
    allowed_isolation_modes:
      - prefix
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
`, t.TempDir())
}

// volumeTenantNode creates a volume-isolated tenant on node and returns the
// node as seen by the tenant's own database admin: the same listeners, the
// tenant's client identity.
func volumeTenantNode(t *testing.T, node *multiProtoNode) (*multiProtoNode, string) {
	t.Helper()
	rest := multiProtocols[0]
	sysConn := node.cliArgsFor(rest)
	createVolumePoolCLI(t, node.cli, sysConn, "default")

	tenantID := fmt.Sprintf("objvol-%d", time.Now().UnixNano())
	adminArgs := adminCSRArgsForDataRootTenant(t, node.cli, sysConn, tenantID+"-admin")
	adminKeyPath := filepath.Join(filepath.Dir(adminArgs[3]), "key.pem")
	adminCertDir := t.TempDir()
	out, err := runQRDB(t, node.cli, sysConn, append([]string{"--output", "json", "tenant", "create",
		"--id", tenantID,
		"--name", "Objstore Volume Tenant",
		"--isolation-type", "volume",
		"--barrier-auto-unseal",
		"--out", adminCertDir,
	}, adminArgs...)...)
	if err != nil {
		t.Fatalf("tenant create: %v\noutput: %s", err, out)
	}
	conn := provisionTenantCLIIdentity(t, node.ca, node.restPort,
		filepath.Join(adminCertDir, "admin-cert.pem"), adminKeyPath, tenantID)

	tenant := *node
	tenant.clientCert = connFlag(t, conn, "--cert-file")
	tenant.clientKey = connFlag(t, conn, "--key-file")
	return &tenant, tenantID
}

// connFlag returns the value of flag in a CLI connection argument list.
func connFlag(t *testing.T, conn []string, flag string) string {
	t.Helper()
	for i := 0; i+1 < len(conn); i++ {
		if conn[i] == flag {
			return conn[i+1]
		}
	}
	t.Fatalf("connection args %v carry no %s", conn, flag)
	return ""
}

// TestObjstoreVolumeIsolation_CreateRefused_PerProtocol: a volume-isolated
// tenant's create of an objstore database is refused with
// BACKEND_ISOLATION_CONFLICT on every transport, the refusal names why
// (key names visible, data outside the tenant's root), and no database is
// left behind. Owner ruling 1897 makes every tenant isolated; on main the
// refusal applies to every isolation but prefix, so an isolated tenant
// cannot create an objstore database at all (plan 1862 Q4 is the owner's).
func TestObjstoreVolumeIsolation_CreateRefused_PerProtocol(t *testing.T) {
	node := startMultiProtocolNodeWithConfig(t, "pebble", objstoreIsolationTenantYAML(t))
	tenant, _ := volumeTenantNode(t, node)

	const reasonClause = "exposes key names outside the encryption and places data outside the data root"
	for _, proto := range multiProtocols {
		name := "blobs-" + proto.name
		out, err := runCLIProto(t, tenant, proto, "database", "create", name, "--backend", "objstore")
		if err == nil {
			t.Fatalf("[%s] a volume tenant created objstore database %q:\n%s", proto.name, name, out)
		}
		for _, want := range []string{strconv.Quote(name), reasonClause, `"volume"-isolated tenant`} {
			if !strings.Contains(out, want) {
				t.Fatalf("[%s] refusal does not carry %q:\n%s", proto.name, want, out)
			}
		}
		list, err := runCLIProto(t, tenant, proto, "database", "list")
		if err != nil {
			t.Fatalf("[%s] database list: %v\n%s", proto.name, err, list)
		}
		if strings.Contains(list, name) {
			t.Fatalf("[%s] database list shows %q, whose create was refused:\n%s", proto.name, name, list)
		}
	}

	// The structured refusal over REST: the class and the reason travel as
	// code and metadata, not only as the message.
	client := mtlsHTTPClientFromFiles(t, node.ca, tenant.clientCert, tenant.clientKey, 20*time.Second)
	body, status := iraftAPIPost(t, client, fmt.Sprintf("https://127.0.0.1:%d/v1/databases", node.restPort),
		map[string]any{"name": "blobs-raw", "backend": "objstore"})
	if status < 400 || status >= 500 {
		t.Fatalf("REST create status %d, want a 4xx refusal: %s", status, body)
	}
	var refusal struct {
		Code     string            `json:"code"`
		Metadata map[string]string `json:"metadata"`
	}
	if err := json.Unmarshal(body, &refusal); err != nil {
		t.Fatalf("decode refusal: %v\n%s", err, body)
	}
	if refusal.Code != "BACKEND_ISOLATION_CONFLICT" {
		t.Fatalf("REST refusal code = %q, want BACKEND_ISOLATION_CONFLICT: %s", refusal.Code, body)
	}
	wantMD := map[string]string{"name": "blobs-raw", "backend": "objstore", "isolation": "volume",
		"reason": "KEY_NAMES_VISIBLE_DATA_OUTSIDE_ROOT"}
	for k, v := range wantMD {
		if refusal.Metadata[k] != v {
			t.Fatalf("REST refusal metadata[%s] = %q, want %q: %s", k, refusal.Metadata[k], v, body)
		}
	}
}
