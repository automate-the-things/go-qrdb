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
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// nodePoolYAML is a node config with no storage.volume_pools: barrier
// tenants land in the built-in pool "node" at <data_dir>/tenants.
const nodePoolYAML = `tenant:
  default_entitlements:
    allowed_isolation_modes:
      - volume
      - raft
    allow_volume_storage: true
    allow_dedicated_raft: true
    allow_dedicated_wal: true
    allow_system_managed_barrier: true
    allowed_volume_pools:
      - node
  default_quotas:
    max_databases: -1
    max_raft_groups: -1
    max_replicas_per_group: -1
    max_total_replicas: -1
    max_dedicated_wal_groups: -1
`

// nodePoolExpectRoot fails unless the tenant's data root is the directory
// <data_dir>/tenants/<id> with mode 0700.
func nodePoolExpectRoot(t *testing.T, label, dataDir, tenantID string) {
	t.Helper()
	base, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		t.Fatalf("%s: EvalSymlinks(%s): %v", label, dataDir, err)
	}
	root := filepath.Join(base, "tenants", tenantID)
	info, err := os.Stat(root)
	if err != nil {
		t.Fatalf("%s: tenant %s data root %s: %v", label, tenantID, root, err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Fatalf("%s: tenant %s data root %s: dir=%v mode=%v, want a 0700 directory",
			label, tenantID, root, info.IsDir(), info.Mode().Perm())
	}
}

// TestNodePool_BarrierTenantWithoutConfiguredPools_StandaloneAndRaft: on
// nodes with no storage.volume_pools a barrier tenant is placed in the
// built-in pool "node", its data root is <data_dir>/tenants/<id> (0700),
// and it re-attaches with its data after a restart.
func TestNodePool_BarrierTenantWithoutConfiguredPools_StandaloneAndRaft(t *testing.T) {
	t.Parallel()
	proto := multiProtocols[0]

	t.Run("standalone", func(t *testing.T) {
		node := startStandaloneModeNodeWithConfig(t, "pebble", nodePoolYAML)
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		mt := volumeMoveTenant{
			tenantID: "np-sa-" + suffix,
			dbName:   "npdata-" + suffix,
			key:      "greeting",
			value:    "before-the-restart-" + suffix,
		}
		createTenant(t, node, proto, mt.tenantID, "Node Pool Tenant", "volume", true)
		if pool := volumeMoveTenantPool(t, node, proto, mt.tenantID); pool != "node" {
			t.Fatalf("[%s] tenant %s placed on pool %q, want node", proto.name, mt.tenantID, pool)
		}
		nodePoolExpectRoot(t, "standalone", node.dataDir, mt.tenantID)
		certPath, keyPath := provisionTenantIdentity(t, node, mt.tenantID, "writer", dataPlanePermissions)
		mt.conn = tenantCLIArgsForProto(node, proto, certPath, keyPath)
		if out, err := runQRDB(t, node.cli, mt.conn, "database", "create", mt.dbName, "--backend", "pebble"); err != nil {
			t.Fatalf("[%s] tenant database create: %v\noutput: %s", proto.name, err, out)
		}
		if out, err := runQRDB(t, node.cli, mt.conn, "--database", mt.dbName, "kv", "put", mt.key, mt.value); err != nil {
			t.Fatalf("[%s] tenant kv put: %v\noutput: %s", proto.name, err, out)
		}

		node.stop(t)
		volumeMoveStandaloneStartAgain(t, node, "[nodepool-standalone-restart] ")

		if pool := volumeMoveTenantPool(t, node, proto, mt.tenantID); pool != "node" {
			t.Fatalf("[%s] after a restart tenant %s is on pool %q, want node", proto.name, mt.tenantID, pool)
		}
		nodePoolExpectRoot(t, "standalone after restart", node.dataDir, mt.tenantID)
		volumeMoveExpectValue(t, node, proto, mt, mt.key, mt.value)
		afterValue := "after-the-restart-" + suffix
		if out, err := runQRDB(t, node.cli, mt.conn, "--database", mt.dbName, "kv", "put", "after", afterValue); err != nil {
			t.Fatalf("[%s] tenant kv put after the restart: %v\noutput: %s", proto.name, err, out)
		}
		volumeMoveExpectValue(t, node, proto, mt, "after", afterValue)
	})

	t.Run("raft", func(t *testing.T) {
		nodes, _ := startMultiProtocolClusterWithNodeConfig(t, 0, func(int) string { return nodePoolYAML })
		suffix := fmt.Sprintf("%d", time.Now().UnixNano())
		mt := volumeMoveTenant{
			tenantID: "np-raft-" + suffix,
			dbName:   "npdata-" + suffix,
			key:      "greeting",
			value:    "before-the-restart-" + suffix,
		}
		createTenant(t, nodes[0], proto, mt.tenantID, "Node Pool Raft Tenant", "raft", true)
		for i, node := range nodes {
			if pool := volumeMoveTenantPool(t, node, proto, mt.tenantID); pool != "node" {
				t.Fatalf("[%s] node %d: tenant %s placed on pool %q, want node", proto.name, i+1, mt.tenantID, pool)
			}
		}
		certPath, keyPath := provisionTenantIdentity(t, nodes[0], mt.tenantID, "writer", dataPlanePermissions)
		var conns [3][]string
		for i, node := range nodes {
			conns[i] = tenantCLIArgsForProto(node, proto, certPath, keyPath)
		}
		mt.conn = conns[0]
		if out, err := runQRDB(t, nodes[0].cli, mt.conn, "database", "create", mt.dbName, "--backend", "pebble"); err != nil {
			t.Fatalf("[%s] tenant database create: %v\noutput: %s", proto.name, err, out)
		}
		volumeMoveClusterPut(t, nodes[0], proto, mt, mt.conn, mt.key, mt.value)
		volumeMoveClusterExpectEverywhere(t, nodes, proto, mt, conns, mt.key, mt.value)
		for i, node := range nodes {
			nodePoolExpectRoot(t, fmt.Sprintf("raft node %d", i+1), node.dataDir, mt.tenantID)
		}

		nodes[2].restart(t, "[nodepool-raft-node3-restart] ")

		nodePoolExpectRoot(t, "raft node 3 after restart", nodes[2].dataDir, mt.tenantID)
		if pool := volumeMoveTenantPool(t, nodes[2], proto, mt.tenantID); pool != "node" {
			t.Fatalf("[%s] node 3 after a restart: tenant %s is on pool %q, want node", proto.name, mt.tenantID, pool)
		}
		afterValue := "after-the-restart-" + suffix
		volumeMoveClusterPut(t, nodes[2], proto, mt, conns[2], "after", afterValue)
		volumeMoveClusterExpectEverywhere(t, nodes, proto, mt, conns, "after", afterValue)
		volumeMoveClusterExpectEverywhere(t, nodes, proto, mt, conns, mt.key, mt.value)
	})
}
