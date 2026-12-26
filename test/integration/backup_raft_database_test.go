// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	raftBackupTenant   = "raft-backup"
	raftBackupDatabase = "orders"
)

// startRaftDatabaseBackupNode starts a single-node daemon that can hold a
// raft-isolated tenant (writeDataRootTenantConfig's "default" volume pool) and
// keeps its backups in backupDir. Every node it starts has its own data
// directory and volume pool; two nodes share only the backup repository and
// the directory of its keys.
func startRaftDatabaseBackupNode(t *testing.T, bin, cli, backupDir, backupKeyDir, prefix string) *restoreDRNode {
	t.Helper()

	ca := generateTestCA(t)
	nodeCert, nodeKey := ca.generateNodeCert(t)
	raftPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 2)
	n := &restoreDRNode{
		ca:           ca,
		dataDir:      t.TempDir(),
		backupDir:    backupDir,
		backupKeyDir: backupKeyDir,
		adminPort:    tcpPorts[0],
		grpcPort:     tcpPorts[1],
	}
	n.startArgs = []string{
		"start",
		"--config", writeDataRootTenantConfig(t, t.TempDir()),
		"--listen", fmt.Sprintf("0.0.0.0:%d", raftPort),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPort),
		"--data-dir", n.dataDir,
		"--backup-dir", n.backupDir,
		"--backup-key-dir", n.backupKeyDir,
		"--sm", "pebble",
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", raftPort),
		"--shard-id", "1",
		"--replica-id", "1",
		"--admin-port", strconv.Itoa(n.adminPort),
		"--grpc-port", strconv.Itoa(n.grpcPort),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", nodeCert,
		"--tls-key-file", nodeKey,
	}
	n.proc = startNode(t, bin, n.startArgs, prefix)

	waitForBarrierStatusReachable(t, ca, n.adminPort, 90*time.Second)
	initAndUnsealBarrier(t, ca, n.adminPort, "")
	waitForHealthy(t, n.dataDir, 60*time.Second)
	waitForAdmin(t, ca.Pool, n.adminPort, 90*time.Second)
	waitForLeaderViaAdmin(t, ca, []int{n.adminPort}, 60*time.Second)

	n.adminCertPath, n.adminKeyPath = ca.boundAdminCert(t, t.TempDir())
	n.connArgs = restConnArgs(ca, n.adminCertPath, n.adminKeyPath, n.adminPort)
	createVolumePoolCLI(t, cli, n.connArgs, "default")
	waitForReportedRaftTenantFeatures(t,
		mtlsHTTPClientFromFiles(t, ca, n.adminCertPath, n.adminKeyPath, 15*time.Second), n.adminPort)
	return n
}

// provisionRaftDatabase creates the raft-isolated tenant and its raft database,
// and returns the tenant's CLI connection and the ID of the database's shard.
func provisionRaftDatabase(t *testing.T, cli string, node *restoreDRNode) ([]string, uint64) {
	t.Helper()

	adminArgs := adminCSRArgsForDataRootTenant(t, cli, node.connArgs, raftBackupTenant+"-admin")
	certDir := t.TempDir()
	if out, err := runQRDB(t, cli, node.connArgs, append([]string{"tenant", "create",
		"--id", raftBackupTenant, "--name", "Raft Backup Tenant",
		"--isolation-type", "raft", "--barrier-auto-unseal", "--out", certDir,
	}, adminArgs...)...); err != nil {
		t.Fatalf("tenant create: %v\noutput: %s", err, out)
	}
	tenantConn := provisionTenantCLIIdentity(t, node.ca, node.adminPort,
		filepath.Join(certDir, "admin-cert.pem"),
		filepath.Join(filepath.Dir(adminArgs[3]), "key.pem"), raftBackupTenant)

	out, err := runQRDB(t, cli, tenantConn, "--output", "json", "database", "create", raftBackupDatabase,
		"--backend", "raft", "--cluster-mode", "local")
	if err != nil {
		t.Fatalf("database create: %v\noutput: %s", err, out)
	}
	var db struct {
		ShardID uint64 `json:"shardId"`
	}
	if err := json.Unmarshal([]byte(out), &db); err != nil {
		t.Fatalf("decode database create output: %v\noutput: %s", err, out)
	}
	if db.ShardID <= 1 {
		t.Fatalf("database shard ID = %d; want a shard of its own, not the system shard", db.ShardID)
	}
	return append(slices.Clone(tenantConn), "--database", raftBackupDatabase), db.ShardID
}

// statusShardIDs returns the IDs of the shards `qrdb admin status` lists.
func statusShardIDs(t *testing.T, cli string, connArgs []string) []uint64 {
	t.Helper()
	out, err := runQRDB(t, cli, connArgs, "--output", "json", "admin", "status")
	if err != nil {
		t.Fatalf("admin status: %v\noutput: %s", err, out)
	}
	var status struct {
		Shards []struct {
			ShardID uint64 `json:"shard_id"`
		} `json:"shards"`
	}
	if err := json.Unmarshal([]byte(out), &status); err != nil {
		t.Fatalf("decode admin status output: %v\noutput: %s", err, out)
	}
	ids := make([]uint64, 0, len(status.Shards))
	for _, s := range status.Shards {
		ids = append(ids, s.ShardID)
	}
	return ids
}

// TestBackupRestore_CLI_RaftDatabase backs up a raft database that has its own
// shard and restores it with `qrdb backup restore` onto a replacement node.
//
// The replacement node provisions the same tenant and database, so it serves
// the same shard ID, but the database is empty there: the value can only come
// from the backup. Restoring onto the original node would not show that, since
// a shard that already holds everything in the backup keeps its state.
//
// The database has one voting replica, the case an online restore serves.
func TestBackupRestore_CLI_RaftDatabase(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	backupDir, backupKeyDir := t.TempDir(), t.TempDir()
	const key, value = "order/1", "backed-up"

	source := startRaftDatabaseBackupNode(t, bin, cli, backupDir, backupKeyDir, "[raft-db-source] ")
	sourceDB, shardID := provisionRaftDatabase(t, cli, source)

	// The snapshot must be ahead of the log of the replacement's new shard;
	// the further writes put it there.
	const writes = 50
	for i := 1; i <= writes; i++ {
		if out, err := runQRDBRetryingUnavailable(t, cli, sourceDB, "kv", "put",
			fmt.Sprintf("order/%d", i), value); err != nil {
			t.Fatalf("kv put order/%d: %v\noutput: %s", i, err, out)
		}
	}

	shards := statusShardIDs(t, cli, source.connArgs)
	if !slices.Contains(shards, shardID) {
		t.Fatalf("admin status lists shards %v; want the database's shard %d among them", shards, shardID)
	}

	out, err := runQRDB(t, cli, source.connArgs, "--output", "json", "backup", "create",
		"--destination", "/backups/raft-db",
		"--encryption-key-file", writeIntegrationKeyFile(t, backupKeyDir, 1))
	if err != nil {
		t.Fatalf("backup create: %v\noutput: %s", err, out)
	}
	backup := decodeBackupInfoDisplay(t, out)
	if backup.Status != "complete" || backup.ShardCount != len(shards) {
		t.Fatalf("backup = %+v; want status complete and the %d shards %v", backup, len(shards), shards)
	}
	stopNode(t, source.proc, nodeStopTimeout)

	replacement := startRaftDatabaseBackupNode(t, bin, cli, backupDir, backupKeyDir, "[raft-db-replacement] ")
	replacementDB, replacementShardID := provisionRaftDatabase(t, cli, replacement)
	if replacementShardID != shardID {
		t.Fatalf("replacement database has shard %d; want %d, the shard in the backup", replacementShardID, shardID)
	}
	if out, err := runQRDBRetryingUnavailable(t, cli, replacementDB, "kv", "get", key); err == nil || !strings.Contains(out, "key not found") {
		t.Fatalf("kv get %s on the replacement before the restore = %q, %v; want key not found", key, out, err)
	}

	out, err = runQRDB(t, cli, replacement.connArgs, "--output", "json", "backup", "restore",
		"--id", backup.ID, "--shards", strconv.FormatUint(shardID, 10))
	if err != nil {
		t.Fatalf("backup restore: %v\noutput: %s", err, out)
	}
	var restored backupRestoreDisplay
	if err := json.Unmarshal([]byte(jsonObjectSuffix(out)), &restored); err != nil {
		t.Fatalf("decode backup restore output: %v\noutput: %s", err, out)
	}
	if restored.BackupID != backup.ID || restored.ShardsRestored != 1 || len(restored.Errors) != 0 {
		t.Fatalf("backup restore = %+v; want shard %d of backup %s restored without errors", restored, shardID, backup.ID)
	}

	for _, k := range []string{key, fmt.Sprintf("order/%d", writes)} {
		out, err := runQRDBRetryingUnavailable(t, cli, replacementDB, "kv", "get", k)
		if err != nil {
			t.Fatalf("kv get %s after the restore: %v\noutput: %s", k, err, out)
		}
		if got := strings.TrimSpace(out); got != value {
			t.Fatalf("kv get %s after the restore = %q; want %q", k, got, value)
		}
	}

	// The restored shard takes new writes.
	if out, err := runQRDBRetryingUnavailable(t, cli, replacementDB, "kv", "put", "after", "restore"); err != nil {
		t.Fatalf("kv put after the restore: %v\noutput: %s", err, out)
	}
	if out, err := runQRDBRetryingUnavailable(t, cli, replacementDB, "kv", "get", "after"); err != nil || strings.TrimSpace(out) != "restore" {
		t.Fatalf("kv get of the new write = %q, %v; want %q", out, err, "restore")
	}
}
