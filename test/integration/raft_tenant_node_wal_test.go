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

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
)

// nwTenantID is the tenant of TestRaftTenant_NodeWALHoldsNoTenantEntry_Raft.
const nwTenantID = "nw1"

// nwSystemRootKeyPath is the storage key qrdbd keeps the system barrier's
// sealed root key under when the config names none (pkg/config default).
const nwSystemRootKeyPath = "__sys:seal/root_key"

// TestRaftTenant_NodeWALHoldsNoTenantEntry_Raft proves, on a real 3-node
// cluster, that a tenant's Raft groups never log to the node's own WAL
// (row 1729): every tenant group logs to a WAL under the tenant's key.
//
// A tenant creates two Raft databases without asking for anything about
// their WAL, writes to both and reads back. The cluster is then stopped, and
// each node's own WAL ({data-dir}/wal) is reopened offline under the node's
// system barrier, unsealed with the node's passphrase. The shards it records
// must not include either tenant database's shard. As a control, they must
// include the system shard, so an empty or unreadable WAL cannot pass.
func TestRaftTenant_NodeWALHoldsNoTenantEntry_Raft(t *testing.T) {
	bin := buildBinary(t)
	ca := generateTestCA(t)

	raftPorts := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(raftPorts)

	nodeCertPaths := make([]string, 3)
	nodeKeyPaths := make([]string, 3)
	peerAdminURLs := make(map[string]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		nodeCertPaths[i], nodeKeyPaths[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, iraftTrustDomain)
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
		cmd := spawnNode(t, bin, args, &logWriter{t: t, prefix: fmt.Sprintf("[node%d] ", i+1)})
		cmds[i] = cmd
		t.Cleanup(func() { killNode(t, cmd) })
	}

	const barrierPassphrase = "integration-test-node-wal-secret"
	var wg sync.WaitGroup
	wg.Add(3)
	for i := range 3 {
		go func(idx int) {
			defer wg.Done()
			waitForBarrierStatusReachable(t, ca, adminPorts[idx], 90*time.Second)
			initAndUnsealBarrier(t, ca, adminPorts[idx], barrierPassphrase)
		}(i)
	}
	wg.Wait()
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdminAfterUnseal(t, ca.Pool, cmds[i], adminPorts[i])
	}
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	sysClient := mtlsHTTPClient(t, ca, 15*time.Second)
	createVolumePoolREST(t, sysClient, leaderPort, "default")
	waitForVolumePoolReady(t, sysClient, leaderPort, "default", len(dataDirs), 60*time.Second)

	adminKeyPEM, tBody, tStatus := createRaftTenant(t, sysClient, leaderPort, nwTenantID, "Node WAL Tenant")
	if tStatus != http.StatusCreated && tStatus != http.StatusOK {
		t.Fatalf("create tenant: status %d", tStatus)
	}
	raftAdminClient := raftTenantAdminClient(t, ca, adminKeyPEM, tBody)
	raftAdminClient = seatTenantProvisioner(t, ca, leaderPort, nwTenantID, raftAdminClient, false)
	roleBody, rStatus := iraftAPIPost(t, raftAdminClient,
		fmt.Sprintf("https://127.0.0.1:%d/roles", leaderPort),
		map[string]interface{}{
			"name": "db-admin", "tenant_id": nwTenantID,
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
	tenantCertPath, tenantKeyPath := ca.generateClientCertForTenant(t, nwTenantID)
	createBoundUser(t, raftAdminClient, leaderPort,
		map[string]interface{}{
			"username": "admin", "email": "admin@" + nwTenantID + ".example.com", "tenant_id": nwTenantID,
			"role_ids": []string{roleResp.ID},
		}, tenantCertPath)
	tenantClient := mtlsHTTPClientFromFiles(t, ca, tenantCertPath, tenantKeyPath, 15*time.Second)

	// Two tenant Raft databases, neither asking for anything about its WAL.
	dbNames := []string{"orders", "events"}
	tenantShards := make(map[uint64]string, len(dbNames))
	for _, name := range dbNames {
		body, status := iraftAPIPost(t, tenantClient,
			fmt.Sprintf("https://127.0.0.1:%d/v1/databases", leaderPort),
			map[string]interface{}{"name": name, "backend": "pebble", "replicas": 3})
		if status != http.StatusCreated && status != http.StatusOK {
			t.Fatalf("create database %q: status %d, body: %s", name, status, body)
		}
		var info struct {
			ShardID uint64 `json:"shardId"`
		}
		pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
			data, st := iraftAPIGetTolerant(t, tenantClient,
				fmt.Sprintf("https://127.0.0.1:%d/v1/databases/%s", leaderPort, name))
			return st == http.StatusOK && json.Unmarshal(data, &info) == nil && info.ShardID != 0
		})
		if info.ShardID == 0 {
			t.Fatalf("database %q reports no shard ID", name)
		}
		if info.ShardID == 1 {
			t.Fatalf("database %q reports the system shard (1) as its own", name)
		}
		tenantShards[info.ShardID] = name
	}
	for i, port := range adminPorts {
		t.Logf("waiting for shard count >= 3 on node %d", i+1)
		waitForShardCount(t, sysClient, port, 1+len(dbNames), 120*time.Second)
	}

	// Each database commits entries through its group's log, and every node
	// has applied them: a write is read back from each node.
	const numKeys = 10
	for _, name := range dbNames {
		for k := range numKeys {
			key := fmt.Sprintf("%s/%04d", name, k)
			val := []byte(fmt.Sprintf("%s-value-%d", name, k))
			if !pollUntil(60*time.Second, 200*time.Millisecond, func() bool {
				st, err := dbScopedPutTolerant(t, tenantClient, leaderPort, name, key, val)
				return err == nil && st == http.StatusNoContent
			}) {
				t.Fatalf("timed out writing %s key %q", name, key)
			}
		}
	}
	for i := range 3 {
		port := adminPorts[i]
		for _, name := range dbNames {
			key := fmt.Sprintf("%s/%04d", name, numKeys-1)
			want := fmt.Sprintf("%s-value-%d", name, numKeys-1)
			var got []byte
			var st int
			pollUntil(60*time.Second, 200*time.Millisecond, func() bool {
				got, st = dbScopedGetTolerant(t, tenantClient, port, name, key)
				return st == http.StatusOK && string(got) == want
			})
			if st != http.StatusOK || string(got) != want {
				t.Fatalf("node %d: %s key %q = %q (status %d), want %q", i+1, name, key, got, st, want)
			}
		}
	}

	// Stop every node: the node WAL's directory lock and the seal store are
	// released only when the process exits.
	for i, cmd := range cmds {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Logf("signal node %d: %v", i+1, err)
		}
	}
	for _, cmd := range cmds {
		_ = awaitNodeExit(t, cmd, nodeStopTimeout)
	}

	for i := range 3 {
		held := nodeWALShards(t, dataDirs[i], barrierPassphrase)
		if !held[1] {
			t.Fatalf("node %d: the node WAL records no entry of the system shard (1): the check below proves nothing (shards %v)",
				i+1, held)
		}
		for shardID, name := range tenantShards {
			if held[shardID] {
				t.Fatalf("node %d: the node WAL holds an entry of tenant %s's database %q (shard %d)",
					i+1, nwTenantID, name, shardID)
			}
		}
		t.Logf("node %d PASS: node WAL holds shards %v, none of the tenant's %v", i+1, held, tenantShards)
	}
}

// nodeWALShards reopens a stopped node's own WAL ({dataDir}/wal) the way
// qrdbd does: under the system barrier, built from the node's seal store and
// unsealed with its passphrase. It returns the set of shards the WAL records
// a node entry for.
func nodeWALShards(t *testing.T, dataDir, passphrase string) map[uint64]bool {
	t.Helper()
	ctx := context.Background()

	store, _, err := sealretire.Open(filepath.Join(dataDir, "seal"), nil)
	if err != nil {
		t.Fatalf("open the seal store of %s: %v", dataDir, err)
	}
	backend := seal.NewStorageAdapter(store)
	registry, err := seal.NewSystemStrategyRegistry(nil, 0, 0)
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewSystemStrategyRegistry: %v", err)
	}
	strategies, err := seal.ResolveSystemStrategies(registry, seal.StrategyPassphrase,
		seal.PersistedStrategyFrom(ctx, backend, nwSystemRootKeyPath))
	if err != nil {
		_ = store.Close()
		t.Fatalf("ResolveSystemStrategies: %v", err)
	}
	cfg := seal.BarrierConfig{RootKeyPath: nwSystemRootKeyPath, DeploymentID: 1}
	for _, s := range strategies {
		cfg.PreferenceOrder = append(cfg.PreferenceOrder, s.ID())
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), backend, cfg, strategies...)
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	// A barrier's Close closes the store under it.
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
