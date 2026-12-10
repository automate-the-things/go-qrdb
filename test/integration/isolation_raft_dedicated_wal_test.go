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

//go:build integration

package integration_test

// TestRaftTenant_NodeWALHoldsNoTenantEntry_Raft proves, across a real
// three-node qrdbd cluster, that every Raft group of a raft tenant writes its
// log to a WAL under the tenant's key and none to the node's WAL (row 1729,
// slice 10):
//
//   - two raft databases, created with no WAL option at all, each report
//     dedicatedWal=true and get a WAL under the tenant DataRoot
//     ({DataRoot}/databases/<name>/wal) on every replica;
//   - the plaintext values written to them never appear in those WAL files,
//     which are sealed by the tenant barrier;
//   - with the cluster stopped, each node's own WAL (<data-dir>/wal), opened
//     under the node's system barrier, holds no entry of either database's
//     shard; it does hold the system shard, so the empty answer is a WAL
//     that was read, not one that records nothing;
//   - both databases survive a full-cluster SIGTERM, restart and unseal.
//
// It reuses the SPIFFE-SAN node certs and the volume-pool fixtures of the
// IsolationRaft tests (writeIsolationRaftConfig).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
)

const dwTenantID = "t1"

// TestIsolationRaftDedicatedWAL_EndToEnd is the Phase-3 Stage-B per-tenant-WAL
// end-to-end integration test.
func TestRaftTenant_NodeWALHoldsNoTenantEntry_Raft(t *testing.T) {
	bin := buildBinary(t)
	ca := generateTestCA(t)

	raftPorts := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(raftPorts)

	nodeCertPaths := make([]string, 3)
	nodeKeyPaths := make([]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		nodeCertPaths[i], nodeKeyPaths[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, iraftTrustDomain)
	}

	peerAdminURLs := make(map[string]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])
	}

	dataDirs := make([]string, 3)
	volumePoolDirs := make([]string, 3)
	configPaths := make([]string, 3)
	for i := range 3 {
		dataDirs[i] = t.TempDir()
		volumePoolDirs[i] = t.TempDir()
		configPaths[i] = writeIsolationRaftConfig(t, volumePoolDirs[i], peerAdminURLs)
	}

	startCluster := func(tag string) []*exec.Cmd {
		cmds := make([]*exec.Cmd, 3)
		for i := range 3 {
			args := []string{
				"start",
				"--config", configPaths[i],
				"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[i]),
				"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
				"--data-dir", dataDirs[i],
				"--sm", "pebble",
				"--discovery", "static",
				"--peers", peersFlag,
				"--member-identities", memberIdentitiesFlag(t, nodeCertPaths[:]),
				"--shard-id", "1",
				"--replica-id", fmt.Sprintf("%d", i+1),
				"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
				"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
				"--cluster-trust-domain", iraftTrustDomain,
				"--tls-ca-file", ca.CertPath,
				"--tls-cert-file", nodeCertPaths[i],
				"--tls-key-file", nodeKeyPaths[i],
			}
			cmd := spawnNode(t, bin, args, &logWriter{t: t, prefix: fmt.Sprintf("[node%d-%s] ", i+1, tag)})
			cmds[i] = cmd
			t.Cleanup(func() {
				killNode(t, cmd)
			})
		}
		return cmds
	}

	const barrierPassphrase = "integration-test-barrier-secret"

	unsealAll := func(initialize bool) {
		var wg sync.WaitGroup
		wg.Add(3)
		for i := range 3 {
			go func(idx int) {
				defer wg.Done()
				waitForBarrierStatusReachable(t, ca, adminPorts[idx], 90*time.Second)
				if initialize {
					initAndUnsealBarrier(t, ca, adminPorts[idx], barrierPassphrase)
					return
				}
				_, st := iraftAPIPost(t, mtlsHTTPClient(t, ca, 10*time.Second),
					fmt.Sprintf("https://127.0.0.1:%d/v1/barrier/unseal", adminPorts[idx]),
					map[string]interface{}{"secret": []byte(barrierPassphrase)})
				if st != http.StatusNoContent {
					t.Errorf("unseal node %d: status %d", idx+1, st)
				}
			}(i)
		}
		wg.Wait()
	}

	// ---------------------------------------------------------------------------
	// Phase 1: start + unseal.
	// ---------------------------------------------------------------------------
	cmds := startCluster("R1")
	unsealAll(true)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdminAfterUnseal(t, ca.Pool, cmds[i], adminPorts[i])
	}
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	sysClient := mtlsHTTPClient(t, ca, 15*time.Second)

	createVolumePoolREST(t, sysClient, leaderPort, "default")
	waitForVolumePoolReady(t, sysClient, leaderPort, "default", len(dataDirs), 60*time.Second)

	// ---------------------------------------------------------------------------
	// Phase 2: tenant + role + user.
	// ---------------------------------------------------------------------------
	adminKeyPEM, tBody, tStatus := createRaftTenant(t, sysClient, leaderPort, dwTenantID, "Test Tenant 1")
	if tStatus != http.StatusCreated && tStatus != http.StatusOK {
		t.Fatalf("create tenant: status %d", tStatus)
	}

	// The system tenant can no longer provision records inside another
	// tenant's IAM at all (owner ruling, 2026-10-01), so this authenticates
	// as the tenant's own onboarded admin; its built-in Admin role lets it seat a second account with
	// Admin and Operator (seatTenantProvisioner), which creates the role
	// from what it holds (the grant rule, go-qrdb#1278).
	raftAdminClient := raftTenantAdminClient(t, ca, adminKeyPEM, tBody)
	raftAdminClient = seatTenantProvisioner(t, ca, leaderPort, dwTenantID, raftAdminClient, false)
	roleBody, rStatus := iraftAPIPost(t, raftAdminClient,
		fmt.Sprintf("https://127.0.0.1:%d/roles", leaderPort),
		map[string]interface{}{
			"name": "db-admin", "tenant_id": dwTenantID,
			"permissions": []string{
				"databases:create", "databases:create_raft",
				"databases:read", "databases:list", "kv:put", "kv:get",
			},
		})
	if rStatus != http.StatusCreated && rStatus != http.StatusOK {
		t.Fatalf("create role: status %d, body: %s", rStatus, roleBody)
	}
	var roleResp struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(roleBody, &roleResp); err != nil || roleResp.ID == "" {
		t.Fatalf("decode role ID: %s", roleBody)
	}
	tenantCertPath, tenantKeyPath := ca.generateClientCertForTenant(t, dwTenantID)
	createBoundUser(t, raftAdminClient, leaderPort,
		map[string]interface{}{
			"username": "admin", "email": "admin@" + dwTenantID + ".example.com", "tenant_id": dwTenantID,
			"role_ids": []string{roleResp.ID},
		}, tenantCertPath)

	// ---------------------------------------------------------------------------
	// Phase 3: create two raft databases with no WAL option at all.
	// ---------------------------------------------------------------------------
	tenantClient := mtlsHTTPClientFromFiles(t, ca, tenantCertPath, tenantKeyPath, 15*time.Second)

	dbNames := []string{"ledger1", "ledger2"}
	shardIDs := make(map[string]uint64, len(dbNames))
	for _, name := range dbNames {
		body, status := iraftAPIPost(t, tenantClient,
			fmt.Sprintf("https://127.0.0.1:%d/v1/databases", leaderPort),
			map[string]interface{}{"name": name, "backend": "pebble", "replicas": 3})
		if status != http.StatusCreated && status != http.StatusOK {
			t.Fatalf("create database %q: status %d, body: %s", name, status, body)
		}
		var info struct {
			ShardID      uint64 `json:"shardId"`
			DedicatedWAL bool   `json:"dedicatedWal"`
		}
		pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
			data, st := iraftAPIGetTolerant(t, tenantClient,
				fmt.Sprintf("https://127.0.0.1:%d/v1/databases/%s", leaderPort, name))
			return st == http.StatusOK && json.Unmarshal(data, &info) == nil && info.ShardID != 0
		})
		if info.ShardID == 0 {
			t.Fatalf("database %q has no shard ID", name)
		}
		if !info.DedicatedWAL {
			t.Fatalf("database %q (shard %d) must report dedicatedWal=true: every tenant group's log is on the tenant-key WAL", name, info.ShardID)
		}
		shardIDs[name] = info.ShardID
	}

	// system(1) + ledger1 + ledger2 = 3 shards per node at least.
	for i, port := range adminPorts {
		t.Logf("waiting for shard count >= 3 on node %d", i+1)
		waitForShardCount(t, sysClient, port, 3, 120*time.Second)
	}

	// ---------------------------------------------------------------------------
	// Phase 4: write data to both databases.
	// ---------------------------------------------------------------------------
	const numKeys = 15
	values := make(map[string][]string, len(dbNames))
	for _, name := range dbNames {
		vals := make([]string, numKeys)
		for i := range numKeys {
			vals[i] = fmt.Sprintf("%s-TENANT-SECRET-%d", strings.ToUpper(name), i)
		}
		values[name] = vals
	}

	writeAll := func(dbName string, vals []string) {
		wDeadline := time.Now().Add(120 * time.Second)
		for i := range numKeys {
			key := fmt.Sprintf("%s/%04d", dbName, i)
			if !pollUntil(time.Until(wDeadline), 200*time.Millisecond, func() bool {
				st, err := dbScopedPutTolerant(t, tenantClient, leaderPort, dbName, key, []byte(vals[i]))
				return err == nil && st == http.StatusNoContent
			}) {
				t.Fatalf("timed out writing %s key %q", dbName, key)
			}
			if i == 0 {
				wDeadline = time.Now().Add(30 * time.Second)
			}
		}
	}
	for _, name := range dbNames {
		writeAll(name, values[name])
	}

	readBackAll := func(client *http.Client, port int, dbName string, vals []string) {
		for i := range numKeys {
			key := fmt.Sprintf("%s/%04d", dbName, i)
			var got []byte
			var st int
			pollUntil(60*time.Second, 200*time.Millisecond, func() bool {
				got, st = dbScopedGetTolerant(t, client, port, dbName, key)
				return st == http.StatusOK
			})
			if st != http.StatusOK {
				t.Fatalf("%s key %q read timed out (status %d)", dbName, key, st)
			}
			if string(got) != vals[i] {
				t.Fatalf("%s key %q = %q, want %q", dbName, key, got, vals[i])
			}
		}
	}
	for _, name := range dbNames {
		readBackAll(tenantClient, leaderPort, name, values[name])
	}

	// ---------------------------------------------------------------------------
	// Assertion (a): every database's tenant-key WAL exists and holds a WAL on
	// every node, and none of the written plaintext is in it.
	//
	// A replica opens the WAL when it starts the shard, which a follower does
	// on its own schedule after the create is applied, so each node is polled.
	// ---------------------------------------------------------------------------
	for i := range 3 {
		for _, name := range dbNames {
			var (
				walDir   string
				empty    bool
				emptyErr error
			)
			pollUntil(60*time.Second, 200*time.Millisecond, func() bool {
				walDir = findDirEndingIn(t, volumePoolDirs[i], filepath.Join("databases", name, "wal"))
				if walDir == "" {
					return false
				}
				empty, emptyErr = dirIsEmpty(walDir)
				return emptyErr == nil && !empty
			})
			if walDir == "" {
				t.Fatalf("assertion (a): node %d: no tenant-key WAL for %q under %s", i+1, name, volumePoolDirs[i])
			}
			if emptyErr != nil {
				t.Fatalf("assertion (a): node %d: dirIsEmpty(%q): %v", i+1, walDir, emptyErr)
			}
			if empty {
				t.Fatalf("assertion (a): node %d: tenant-key WAL %q is empty", i+1, walDir)
			}
			for _, v := range values[name] {
				assertPlaintextAbsentInDir(t, walDir, []byte(v))
			}
		}
	}

	// ---------------------------------------------------------------------------
	// Phase 5: full-cluster SIGTERM.
	// ---------------------------------------------------------------------------
	for i, cmd := range cmds {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Logf("signal node %d: %v", i+1, err)
		}
	}
	for _, cmd := range cmds {
		_ = awaitNodeExit(t, cmd, nodeStopTimeout)
	}

	// ---------------------------------------------------------------------------
	// Assertion (b): each node's own WAL holds no entry of a tenant shard. The
	// system shard (--shard-id 1) is the control: it is on the node WAL.
	// ---------------------------------------------------------------------------
	const systemShardID = uint64(1)
	for i := range 3 {
		held := nodeWALShards(t, configPaths[i], dataDirs[i], barrierPassphrase)
		if !held[systemShardID] {
			t.Fatalf("assertion (b): node %d: the node WAL holds no entry of the system shard %d: the check proves nothing", i+1, systemShardID)
		}
		for _, name := range dbNames {
			if held[shardIDs[name]] {
				t.Fatalf("assertion (b): node %d: the node WAL holds an entry of tenant database %q (shard %d)", i+1, name, shardIDs[name])
			}
		}
	}

	// ---------------------------------------------------------------------------
	// Phase 6: restart + re-unseal + re-attach.
	// ---------------------------------------------------------------------------
	restarted := startCluster("R2")
	unsealAll(false)
	for i := range 3 {
		waitForHealthy(t, dataDirs[i], 60*time.Second)
		waitForAdminAfterUnseal(t, ca.Pool, restarted[i], adminPorts[i])
	}
	leaderPort2 := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	restartClient := mtlsHTTPClient(t, ca, 15*time.Second)
	for i, port := range adminPorts {
		t.Logf("waiting for shard count >= 3 on restarted node %d", i+1)
		waitForShardCount(t, restartClient, port, 3, 120*time.Second)
	}

	// ---------------------------------------------------------------------------
	// Assertion (c): no data loss -- both groups recover from their
	// tenant-key WALs with every value intact.
	// ---------------------------------------------------------------------------
	restartTenantClient := mtlsHTTPClientFromFiles(t, ca, tenantCertPath, tenantKeyPath, 15*time.Second)
	for _, name := range dbNames {
		readBackAll(restartTenantClient, leaderPort2, name, values[name])
	}
}

// nodeWALShards opens a stopped node's own Raft WAL (<dataDir>/wal) under its
// system barrier, built from the node's seal store the way qrdbd's
// initSealSubsystem builds it and unsealed with the passphrase, and returns
// the set of shard IDs the WAL holds an entry for.
func nodeWALShards(t *testing.T, configPath, dataDir, passphrase string) map[uint64]bool {
	t.Helper()
	ctx := context.Background()
	cfg, err := qrdbconfig.Load(configPath)
	if err != nil {
		t.Fatalf("load %s: %v", configPath, err)
	}
	store, _, err := sealretire.Open(filepath.Join(dataDir, "seal"), nil)
	if err != nil {
		t.Fatalf("open the seal store of %s: %v", dataDir, err)
	}
	defer func() { _ = store.Close() }()
	backend := seal.NewStorageAdapter(store)
	registry, err := seal.NewSystemStrategyRegistry(nil, cfg.Seal.ShamirThreshold, cfg.Seal.ShamirTotal)
	if err != nil {
		t.Fatalf("system strategy registry: %v", err)
	}
	strategies, err := seal.ResolveSystemStrategies(registry, seal.StrategyID(cfg.Seal.Strategy),
		seal.PersistedStrategyFrom(ctx, backend, cfg.Seal.RootKeyPath))
	if err != nil {
		t.Fatalf("resolve system strategies: %v", err)
	}
	barrierCfg := seal.BarrierConfig{RootKeyPath: cfg.Seal.RootKeyPath, DeploymentID: cfg.Raft.DeploymentID}
	for _, s := range strategies {
		barrierCfg.PreferenceOrder = append(barrierCfg.PreferenceOrder, s.ID())
	}
	barrier, err := seal.NewStorageBarrier(slog.Default(), backend, barrierCfg, strategies...)
	if err != nil {
		t.Fatalf("system barrier of %s: %v", dataDir, err)
	}
	defer func() { _ = barrier.Close() }()
	if err := barrier.Unseal(ctx, seal.MustCredentials(ctx, []byte(passphrase))); err != nil {
		t.Fatalf("unseal the system barrier of %s: %v", dataDir, err)
	}
	wal, err := waldb.Open(filepath.Join(dataDir, "wal"), waldb.WithBarrier(barrier.EpochBarrier()))
	if err != nil {
		t.Fatalf("open the node WAL of %s: %v", dataDir, err)
	}
	defer func() { _ = wal.Close() }()
	infos, err := wal.ListNodeInfo()
	if err != nil {
		t.Fatalf("ListNodeInfo on the node WAL of %s: %v", dataDir, err)
	}
	held := make(map[uint64]bool, len(infos))
	for _, ni := range infos {
		held[ni.ShardID] = true
	}
	return held
}

// findDirEndingIn walks root and returns the first directory whose path ends in
// suffix, or "" when none is found.
func findDirEndingIn(t *testing.T, root, suffix string) string {
	t.Helper()
	var found string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || found != "" {
			return nil
		}
		if d.IsDir() && strings.HasSuffix(path, string(os.PathSeparator)+suffix) {
			found = path
		}
		return nil
	})
	return found
}

// dirIsEmpty reports whether dir contains no entries.
func dirIsEmpty(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	return len(entries) == 0, nil
}

// assertPlaintextAbsentInDir fails the test if needle appears in the raw bytes
// of any file under dir, proving the dir's contents are encrypted at rest.
func assertPlaintextAbsentInDir(t *testing.T, dir string, needle []byte) {
	t.Helper()
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil
		}
		if bytes.Contains(data, needle) {
			t.Fatalf("plaintext %q found in WAL file %q (not encrypted at rest)", needle, path)
		}
		return nil
	})
}
