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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestCluster_HealthEndpoint(t *testing.T) {
	adminPorts, _, ca := startThreeNodeCluster(t, "pebble")

	for i, port := range adminPorts {
		code := httpHealth(t, ca.Pool, port)
		if code != http.StatusOK {
			t.Errorf("node %d: health=%d, want 200", i+1, code)
		}
	}
}

func TestCluster_StatusEndpoint(t *testing.T) {
	adminPorts, _, ca := startThreeNodeCluster(t, "pebble")

	for i, port := range adminPorts {
		status := httpStatus(t, ca, port)
		if status["node_id"] == nil {
			t.Errorf("node %d: status missing node_id", i+1)
		}
		if status["raft_address"] == nil {
			t.Errorf("node %d: status missing raft_address", i+1)
		}
		shards, ok := status["shards"].([]interface{})
		if !ok || len(shards) == 0 {
			t.Errorf("node %d: status missing or empty shards", i+1)
		}
	}
}

func TestCluster_LeaderElection(t *testing.T) {
	adminPorts, _, ca := startThreeNodeCluster(t, "pebble")

	// Verify exactly one leader is present.
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	leaderCount := 0
	for _, port := range adminPorts {
		status, _ := httpStatusRaw(t, client, port)
		if status == nil {
			continue
		}
		shards, ok := status["shards"].([]interface{})
		if !ok {
			continue
		}
		for _, s := range shards {
			shard, ok := s.(map[string]interface{})
			if !ok {
				continue
			}
			if isLeader, ok := shard["is_leader"].(bool); ok && isLeader {
				leaderCount++
			}
		}
	}
	if leaderCount != 1 {
		t.Fatalf("expected exactly 1 leader, got %d", leaderCount)
	}
}

// clusterTestTrustDomain is the SPIFFE trust domain for
// TestCluster_MembershipAdd_ForwardsToLeader's node certificates. It matches
// the qrdbd default (--cluster-trust-domain "qrdb.cluster"), so the flag
// does not need to be passed explicitly.
const clusterTestTrustDomain = "qrdb.cluster"

// writePeerAdminURLConfig writes a minimal qrdbd YAML config containing only
// the auth.peer_admin_urls block, mapping each node's Raft address to its
// admin (REST) URL. The peerAdminRegistry's fallback path assumes every peer
// shares the SAME admin port (true for real multi-host deployments, one
// admin port per host), which does not hold in this single-host,
// distinct-admin-port-per-node test harness -- so tests that exercise
// cross-node leader resolution must supply explicit registrations via this
// config, mirroring writeIsolationRaftConfig's peer_admin_urls block.
func writePeerAdminURLConfig(t *testing.T, peerAdminURLs map[string]string) string {
	t.Helper()

	yaml := peerAdminURLsYAML(peerAdminURLs)

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "qrdbd.yaml")
	if err := os.WriteFile(cfgPath, []byte(yaml), 0600); err != nil {
		t.Fatalf("writePeerAdminURLConfig: write: %v", err)
	}
	return cfgPath
}

// peerAdminURLsYAML renders the auth.peer_admin_urls block mapping each Raft
// address to its admin (REST) URL, as a list -- Viper splits map keys on
// ".", which a dotted IP address would not survive.
func peerAdminURLsYAML(peerAdminURLs map[string]string) string {
	lines := "  peer_admin_urls:\n"
	for raftAddr, adminURL := range peerAdminURLs {
		lines += fmt.Sprintf("    - raft_addr: %q\n      admin_url: %q\n", raftAddr, adminURL)
	}
	return "auth:\n" + lines
}

// startThreeNodeClusterSPIFFE is a variant of startThreeNodeCluster (see
// kv_test.go) that issues each node a SPIFFE-SAN certificate instead of a
// plain node certificate, and explicitly registers every peer's admin URL
// (see writePeerAdminURLConfig) instead of relying on the same-admin-port
// fallback. The SPIFFE URI SAN is required for the on-behalf leader-
// forwarding path (pkg/api/rest deriveForwardIdentity / pkg/auth/middleware
// authenticateOnBehalf) to re-authorize a forwarded request as the ORIGINAL
// caller rather than falling back to the forwarding node's own
// (unprivileged) identity.
func startThreeNodeClusterSPIFFE(t *testing.T, smType string) ([]int, []int, *testCA) {
	t.Helper()
	adminPorts, grpcPorts, ca, _ := startThreeNodeClusterSPIFFENodes(t, smType)
	return adminPorts, grpcPorts, ca
}

// startThreeNodeClusterSPIFFENodes is startThreeNodeClusterSPIFFE that also
// returns each node's process, indexed like adminPorts, for a test that
// kills one.
func startThreeNodeClusterSPIFFENodes(t *testing.T, smType string) ([]int, []int, *testCA, []*exec.Cmd) {
	t.Helper()
	cmds := make([]*exec.Cmd, 3)
	bin := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(ports)
	dataDirs := make([]string, 3)

	peerAdminURLs := make(map[string]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])
	}
	cfgPath := writePeerAdminURLConfig(t, peerAdminURLs)

	// Every certificate is issued before any node starts: each node needs
	// every peer's member identity (#556).
	nodeCertPaths := make([]string, 3)
	nodeKeyPaths := make([]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		nodeCertPaths[i], nodeKeyPaths[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, clusterTestTrustDomain)
	}
	memberIDs := memberIdentitiesFlag(t, nodeCertPaths)

	for i := range 3 {
		dataDir := t.TempDir()
		dataDirs[i] = dataDir

		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		nodeCertPath, nodeKeyPath := nodeCertPaths[i], nodeKeyPaths[i]

		args := []string{
			"start",
			"--config", cfgPath,
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", raftAddr,
			"--data-dir", dataDir,
			"--sm", smType,
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", nodeCertPath,
			"--tls-key-file", nodeKeyPath,
		}

		prefix := fmt.Sprintf("[node%d] ", i+1)
		cmds[i] = startNode(t, bin, args, prefix)
	}

	bootstrapNodes(t, ca, adminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	return adminPorts, grpcPorts, ca, cmds
}

// startThreeNodeClusterAllTransports is startThreeNodeClusterSPIFFE with
// QUIC, MCP and the Unix socket also enabled (all three default off), so a
// test can reach every network transport a node serves. It is kept separate
// from startThreeNodeClusterSPIFFE, used by many other tests, so enabling
// these here cannot change their behavior.
func startThreeNodeClusterAllTransports(t *testing.T, smType string) (adminPorts, grpcPorts, quicPorts, mcpPorts []int, unixPaths []string, ca *testCA) {
	t.Helper()
	c := startAllTransportsCluster(t, smType)
	return c.adminPorts, c.grpcPorts, c.quicPorts, c.mcpPorts, c.unixPaths, c.ca
}

// allTransportsCluster is a startThreeNodeClusterAllTransports cluster with
// what a test needs to stop and restart one of its nodes and to read what
// each node logged.
type allTransportsCluster struct {
	bin        string
	ca         *testCA
	adminPorts []int
	grpcPorts  []int
	quicPorts  []int
	mcpPorts   []int
	unixPaths  []string
	dataDirs   []string
	args       [][]string
	cmds       []*exec.Cmd
	logs       []*nodeLog
}

// startAllTransportsCluster starts the cluster startThreeNodeClusterAllTransports
// returns the coordinates of, keeping each node's process, start arguments
// and captured log. The Unix sockets live under os.MkdirTemp rather than
// t.TempDir, whose test-named path can pass the socket path length limit.
func startAllTransportsCluster(t *testing.T, smType string) *allTransportsCluster {
	t.Helper()
	c := &allTransportsCluster{
		bin:        buildBinary(t),
		ca:         generateTestCA(t),
		adminPorts: allocateTCPPorts(t, 3),
		grpcPorts:  allocateTCPPorts(t, 3),
		quicPorts:  allocateTCPPorts(t, 3),
		mcpPorts:   allocateTCPPorts(t, 3),
		unixPaths:  make([]string, 3),
		dataDirs:   make([]string, 3),
		args:       make([][]string, 3),
		cmds:       make([]*exec.Cmd, 3),
		logs:       make([]*nodeLog, 3),
	}
	ports := allocatePorts(t, 3)
	peersFlag := buildPeersFlag(ports)

	peerAdminURLs := make(map[string]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", c.adminPorts[i])
	}
	cfgPath := writePeerAdminURLConfig(t, peerAdminURLs)

	// Every certificate is issued before any node starts: each node needs
	// every peer's member identity (#556).
	nodeCertPaths := make([]string, 3)
	nodeKeyPaths := make([]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		nodeCertPaths[i], nodeKeyPaths[i] = c.ca.generateNodeCertWithSPIFFE(t, raftAddr, clusterTestTrustDomain)
	}
	memberIDs := memberIdentitiesFlag(t, nodeCertPaths)

	for i := range 3 {
		c.dataDirs[i] = t.TempDir()
		sockDir, err := os.MkdirTemp("", "qrdb-all-")
		if err != nil {
			t.Fatalf("socket dir: %v", err)
		}
		t.Cleanup(func() { os.RemoveAll(sockDir) })
		c.unixPaths[i] = filepath.Join(sockDir, "qrdbd.sock")

		c.args[i] = []string{
			"start",
			"--config", cfgPath,
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--data-dir", c.dataDirs[i],
			"--sm", smType,
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", c.adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", c.grpcPorts[i]),
			"--enable-quic", "--quic-port", fmt.Sprintf("%d", c.quicPorts[i]),
			"--enable-mcp", "--mcp-port", fmt.Sprintf("%d", c.mcpPorts[i]),
			"--enable-unix", "--unix-socket-path", c.unixPaths[i],
			"--tls-ca-file", c.ca.CertPath,
			"--tls-cert-file", nodeCertPaths[i],
			"--tls-key-file", nodeKeyPaths[i],
		}
		c.logs[i] = &nodeLog{}
		c.cmds[i] = startNode(t, c.bin, c.args[i], fmt.Sprintf("[node%d] ", i+1), c.logs[i])
	}

	bootstrapNodes(t, c.ca, c.adminPorts...)
	for i, dir := range c.dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdmin(t, c.ca.Pool, c.adminPorts[i], 90*time.Second)
	}

	leaderPort := waitForLeaderViaAdmin(t, c.ca, c.adminPorts, 60*time.Second)
	warmupWrite(t, c.ca, leaderPort, 15*time.Second)
	return c
}

// stop stops node i, giving it grace to shut down.
func (c *allTransportsCluster) stop(t *testing.T, i int) {
	t.Helper()
	stopNode(t, c.cmds[i], 10*time.Second)
	c.cmds[i] = nil
}

// restart starts node i again, after stop, with the arguments it first
// started with, and waits for it to unseal itself. Its log keeps what it logged before the stop.
func (c *allTransportsCluster) restart(t *testing.T, i int) {
	t.Helper()
	c.cmds[i] = startNode(t, c.bin, c.args[i], fmt.Sprintf("[node%d] ", i+1), c.logs[i])
	waitForNodesSelfUnsealed(t, c.ca, c.adminPorts[i])
	waitForHealthy(t, c.dataDirs[i], 60*time.Second)
	waitForAdmin(t, c.ca.Pool, c.adminPorts[i], 90*time.Second)
}

// spareTestShardID is the data shard a startThreeNodeClusterWithSpareSPIFFE
// cluster runs on its 3 control nodes: the last infrastructure shard ID,
// which nothing in qrdbd starts by itself.
const spareTestShardID = shard.InfraMax

// spareClusterReplica is the 4th node of a startThreeNodeClusterWithSpareSPIFFE
// cluster: a running member of the system shard that holds no replica of
// shardID, so its replica ID, Raft address and member identity are a valid --
// but currently unused -- joiner of that shard for an add/remove-forwarding
// test.
type spareClusterReplica struct {
	shardID   uint64
	replicaID uint64
	raftAddr  string
	identity  string
}

// startThreeNodeClusterWithSpareSPIFFE boots a 4-node SPIFFE cluster exactly
// like startThreeNodeClusterSPIFFE and starts a data shard, spareTestShardID,
// whose voters are the first 3 nodes only (the control nodes, whose admin
// ports it returns). The 4th node is the spare: tests add it to, and remove
// it from, that shard.
//
// An add is admitted only while the node at the added address has a live
// feature advertisement (docs/clustering/engineering.md, "Joining a new node
// after activation"), so an invented address can never satisfy it. A node
// renews its own advertisement's lease by writing to the system shard. The
// spare therefore STAYS a member of the system shard: a node removed from
// that shard has every renewal refused, its advertisement lapses about one
// cluster.DefaultLeaseTTL later although its process still runs, and an add
// at its address is then refused with 409 (#2992).
//
// It returns once every control node admits the spare's address
// (waitForSpareAdvertised), so a caller's add never races the advertisement
// and a 409 it gets is a wrong refusal.
func startThreeNodeClusterWithSpareSPIFFE(t *testing.T, smType string) (adminPorts []int, ca *testCA, spare spareClusterReplica) {
	t.Helper()
	bin := buildBinary(t)
	ca = generateTestCA(t)
	const n = 4
	ports := allocatePorts(t, n)
	allAdminPorts := allocateTCPPorts(t, n)
	grpcPorts := allocateTCPPorts(t, n)
	peersFlag := buildPeersFlag(ports)
	dataDirs := make([]string, n)

	peerAdminURLs := make(map[string]string, n)
	for i := range n {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", allAdminPorts[i])
	}
	cfgPath := writePeerAdminURLConfig(t, peerAdminURLs)

	nodeCertPaths := make([]string, n)
	nodeKeyPaths := make([]string, n)
	for i := range n {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		nodeCertPaths[i], nodeKeyPaths[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, clusterTestTrustDomain)
	}
	memberIDs := memberIdentitiesFlag(t, nodeCertPaths)

	for i := range n {
		dataDir := t.TempDir()
		dataDirs[i] = dataDir

		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		nodeCertPath, nodeKeyPath := nodeCertPaths[i], nodeKeyPaths[i]

		args := []string{
			"start",
			"--config", cfgPath,
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", raftAddr,
			"--data-dir", dataDir,
			"--sm", smType,
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", allAdminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", nodeCertPath,
			"--tls-key-file", nodeKeyPath,
		}

		prefix := fmt.Sprintf("[spare-node%d] ", i+1)
		startNode(t, bin, args, prefix)
	}

	bootstrapNodes(t, ca, allAdminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdmin(t, ca.Pool, allAdminPorts[i], 90*time.Second)
	}

	leaderPort := waitForLeaderViaAdmin(t, ca, allAdminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	spareCertPEM, err := os.ReadFile(nodeCertPaths[n-1])
	if err != nil {
		t.Fatalf("startThreeNodeClusterWithSpareSPIFFE: read spare cert: %v", err)
	}
	spareIdentity, err := cluster.MemberIdentityFromPEM(spareCertPEM)
	if err != nil {
		t.Fatalf("startThreeNodeClusterWithSpareSPIFFE: spare member identity: %v", err)
	}
	spare = spareClusterReplica{
		shardID:   spareTestShardID,
		replicaID: n,
		raftAddr:  fmt.Sprintf("127.0.0.1:%d", ports[n-1]),
		identity:  spareIdentity,
	}

	// The 3 control nodes' admin ports, in the same order startThreeNodeClusterSPIFFE
	// would have returned them for a plain 3-node cluster.
	controlPorts := allAdminPorts[:n-1]
	members := make(map[uint64]string, len(controlPorts))
	for i := range controlPorts {
		members[uint64(i+1)] = fmt.Sprintf("127.0.0.1:%d", ports[i])
	}
	for i, port := range controlPorts {
		startDataShard(t, ca, port, &transport.StartShardRequest{
			ShardID: spare.shardID, ReplicaID: uint64(i + 1), Members: members,
		}, 60*time.Second)
	}
	waitForShardLeader(t, ca, controlPorts, spare.shardID, 60*time.Second)
	waitForSpareAdvertised(t, ca, controlPorts, spare, 60*time.Second)
	return controlPorts, ca, spare
}

// startDataShard starts req's replica on the node behind port. Starting a
// founder reads its peers' member identities from the system shard, which an
// election there can refuse for a moment, so a failure is retried until
// window expires.
func startDataShard(t *testing.T, ca *testCA, port int, req *transport.StartShardRequest, window time.Duration) {
	t.Helper()
	admin := daoSDKClient(t, ca, port).Admin()
	var lastErr error
	if !pollUntil(window, 250*time.Millisecond, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		lastErr = admin.StartShard(ctx, req)
		return lastErr == nil
	}) {
		t.Fatalf("start replica %d of shard %d on port %d: still failing after %v: %v",
			req.ReplicaID, req.ShardID, port, window, lastErr)
	}
}

// waitForSpareAdvertised waits until every node behind ports has seen spare's
// live feature advertisement, each through its own watch-fed feature gate. It
// asks with an add whose member identity is malformed: admission runs first
// and answers 409 while the advertisement is unseen, and once admission
// passes the identity is refused with 400, so nothing is ever proposed.
func waitForSpareAdvertised(t *testing.T, ca *testCA, ports []int, spare spareClusterReplica, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	for _, port := range ports {
		var code int
		var body string
		if !pollUntil(time.Until(deadline), 200*time.Millisecond, func() bool {
			code, body = httpMembershipAdd(t, ca, port, spare.shardID, spare.replicaID, spare.raftAddr, "not-a-member-identity")
			switch code {
			case http.StatusBadRequest:
				return true
			case http.StatusConflict, http.StatusServiceUnavailable:
				return false
			}
			t.Fatalf("startThreeNodeClusterWithSpareSPIFFE: admission check of the spare node (%s) on port %d: status %d, body %s, want 400",
				spare.raftAddr, port, code, body)
			return false
		}) {
			t.Fatalf("startThreeNodeClusterWithSpareSPIFFE: the node on port %d has not seen the spare node's (%s) live feature advertisement after %v: last status %d, body %s",
				port, spare.raftAddr, window, code, body)
		}
	}
}

// shardStatus returns shardID's entry in a decoded /status response, or nil
// when the node does not report that shard.
func shardStatus(status map[string]interface{}, shardID uint64) map[string]interface{} {
	shards, _ := status["shards"].([]interface{})
	for _, s := range shards {
		entry, _ := s.(map[string]interface{})
		if id, _ := entry["shard_id"].(float64); uint64(id) == shardID {
			return entry
		}
	}
	return nil
}

// waitForShardLeader is waitForLeaderViaAdmin for one shard of nodes that run
// several: it returns the admin port of the node leading shardID.
func waitForShardLeader(t *testing.T, ca *testCA, ports []int, shardID uint64, timeout time.Duration) int {
	t.Helper()
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	var lastDiag string
	leader := 0
	if !pollUntil(timeout, 100*time.Millisecond, func() bool {
		for _, port := range ports {
			status, diag := httpStatusRaw(t, client, port)
			if diag != "" {
				lastDiag = fmt.Sprintf("port %d: %s", port, diag)
			}
			if isLeader, _ := shardStatus(status, shardID)["is_leader"].(bool); isLeader {
				leader = port
				return true
			}
		}
		return false
	}) {
		t.Fatalf("timed out after %v waiting for a leader of shard %d (last: %s)", timeout, shardID, lastDiag)
	}
	return leader
}

// waitForSettledShardFollower is waitForSettledFollowerView for one shard of
// a node that runs several.
func waitForSettledShardFollower(t *testing.T, ca *testCA, port int, shardID uint64, timeout time.Duration) {
	t.Helper()
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	var lastDiag string
	var last map[string]interface{}
	if !pollUntil(timeout, 100*time.Millisecond, func() bool {
		status, diag := httpStatusRaw(t, client, port)
		if diag != "" {
			lastDiag = diag
		}
		last = shardStatus(status, shardID)
		isLeader, _ := last["is_leader"].(bool)
		replicaID, _ := last["replica_id"].(float64)
		leaderID, _ := last["leader_id"].(float64)
		return !isLeader && leaderID != 0 && leaderID != replicaID
	}) {
		t.Fatalf("timed out after %v waiting for port %d to settle on a non-self leader of shard %d (last entry %v, last error %s)",
			timeout, port, shardID, last, lastDiag)
	}
}

// waitForSettledFollowerView polls port's own /status until it reports a
// non-leader shard whose leader_id is both known (non-zero) and distinct
// from its own replica_id, or the timeout elapses. This guards against
// racing a still-settling election, where a node's cached leader hint can
// transiently point at itself.
func waitForSettledFollowerView(t *testing.T, ca *testCA, port int, timeout time.Duration) {
	t.Helper()
	client := mtlsHTTPClient(t, ca, 5*time.Second)
	var lastDiag string
	if pollUntil(timeout, 100*time.Millisecond, func() bool {
		status, diag := httpStatusRaw(t, client, port)
		if diag != "" {
			lastDiag = diag
		}
		shards, _ := status["shards"].([]interface{})
		for _, s := range shards {
			shard, ok := s.(map[string]interface{})
			if !ok {
				continue
			}
			isLeader, _ := shard["is_leader"].(bool)
			replicaID, _ := shard["replica_id"].(float64)
			leaderID, _ := shard["leader_id"].(float64)
			if !isLeader && leaderID != 0 && leaderID != replicaID {
				return true
			}
		}
		return false
	}) {
		return
	}
	t.Fatalf("timed out after %v waiting for port %d to settle on a non-self leader view (last: %s)",
		timeout, port, lastDiag)
}

// TestCluster_MembershipAdd_ForwardsToLeader drives POST /membership/add
// against a FOLLOWER admin port (not the leader). Before the leader-forward
// fix, AdminService.AddMember buried quicraft.NotLeaderError inside an
// opaque *service.MembershipError, so the REST handler had no leader
// routing information to forward with and the request failed with a
// generic 500 on any node that was not the leader. With the fix, the
// follower recognizes the not-leader condition, forwards the request to the
// real leader over the shared forwardToLeader path (re-signing the
// on-behalf-of assertion so the leader re-authorizes as the original
// "admin" caller, not the forwarding node), and the membership change is
// committed there -- so the follower-originated request succeeds end to
// end, exactly as if it had been issued directly to the leader.
func TestCluster_MembershipAdd_ForwardsToLeader(t *testing.T) {
	adminPorts, ca, spare := startThreeNodeClusterWithSpareSPIFFE(t, "pebble")

	// The replica being added is spare: a real, running 4th node whose
	// address is a valid joiner of the cluster's feature gate -- see
	// startThreeNodeClusterWithSpareSPIFFE's doc comment. A throwaway address
	// invented out of thin air is not admissible once a feature
	// (guarded-writes among them) has activated cluster-wide
	// (*featuregate.UnsupportedReplicaError).
	shardID, newReplicaID := spare.shardID, spare.replicaID

	// Issue the add against a FOLLOWER. A 500 (or any status other than
	// 200 and 503) means the leader-forward fix regressed; a 200 means the
	// follower forwarded the request and the leader committed the
	// membership change. A 503 is the endpoint's documented "leadership is
	// still settling" answer (membershipChangeStatus): addViaFollower
	// re-resolves the leader and a follower and tries again (#2436).
	leaderPort := addViaFollower(t, ca, adminPorts, shardID, newReplicaID, spare.raftAddr, spare.identity, 90*time.Second)

	// Confirm the leader actually applied the membership change. The port
	// addViaFollower resolved as leader before its last attempt may have
	// stepped down since and apply the committed change a moment later.
	var peers map[string]interface{}
	if !pollUntil(10*time.Second, 100*time.Millisecond, func() bool {
		peers = httpPeers(t, ca, leaderPort)
		return membershipPeersContainsReplica(peers, shardID, newReplicaID)
	}) {
		t.Fatalf("leader /peers does not report new replica_id=%d after forwarded add: %v", newReplicaID, peers)
	}
}

// addViaFollower adds replica replicaID (at address, with identity) to
// shardID by POSTing /membership/add to a follower of the 3-node cluster
// behind ports, so the follower must forward it to the leader. It returns
// the admin port of the leader the add was last forwarded to.
//
// A leader change during the call ("leader lost" in the node logs) makes
// the endpoint answer 503: the follower's leader hint is stale or points
// at itself, or the leader stepped down with the change in its log
// (MaybeAppliedError). Those are transient by the endpoint's own contract
// (membershipChangeStatus), so a 503 is retried against a freshly resolved
// leader and follower until window expires -- after first reading the new
// leader's membership, since a change that may have applied must not be
// proposed twice. Any other non-200 status fails the test at once: that is
// the forwarding regression this test exists to catch (#2436).
func addViaFollower(t *testing.T, ca *testCA, ports []int, shardID, replicaID uint64, address, identity string, window time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(window)
	for attempt := 1; ; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("POST /membership/add via a follower: still 503 after %v (%d attempts)", window, attempt-1)
		}
		leaderPort := waitForShardLeader(t, ca, ports, shardID, remaining)
		if attempt > 1 && membershipPeersContainsReplica(httpPeers(t, ca, leaderPort), shardID, replicaID) {
			// The previous attempt's change committed despite its 503.
			return leaderPort
		}
		followerPort := 0
		for _, p := range ports {
			if p != leaderPort {
				followerPort = p
				break
			}
		}
		if followerPort == 0 {
			t.Fatal("no follower admin port found in a 3-node cluster")
		}
		// The election that produced leaderPort may still be settling on
		// the other nodes: a replica that recently lost (or never held)
		// leadership can briefly report a stale/self leader hint until it
		// processes the new leader's first heartbeat. Wait for the
		// follower's OWN /status to report a settled, non-self leader view
		// before issuing the forwarded request, so the test exercises
		// "follower forwards to a genuinely different leader" rather than
		// racing the election.
		waitForSettledShardFollower(t, ca, followerPort, shardID, 30*time.Second)

		code, body := httpMembershipAdd(t, ca, followerPort, shardID, replicaID, address, identity)
		switch code {
		case http.StatusOK:
			return leaderPort
		case http.StatusServiceUnavailable:
			t.Logf("POST /membership/add to follower (port %d), attempt %d: 503 while leadership settles, retrying: %s",
				followerPort, attempt, body)
			time.Sleep(250 * time.Millisecond)
		default:
			t.Fatalf("POST /membership/add to follower (port %d): status %d, body %s, want 200 (forwarded to leader)",
				followerPort, code, body)
		}
	}
}

// TestCluster_MembershipRemove_ForwardsToLeader mirrors
// TestCluster_MembershipAdd_ForwardsToLeader for the removal path: it first
// adds spare, a real 4th node, directly against the LEADER (an
// uncontested setup step, not itself under test -- see
// startThreeNodeClusterWithSpareSPIFFE's doc comment for why spare's address
// and identity are a valid joiner of the cluster's feature gate), then
// issues POST /membership/remove for that replica against a FOLLOWER admin
// port. Before the leader-forward fix this failed the same way AddMember
// did -- quicraft.NotLeaderError buried inside *service.MembershipError
// left the REST handler with no routing information, so any non-leader node
// answered with a generic 500. With the fix in place the follower
// recognizes the not-leader condition, forwards the request over the shared
// forwardToLeader path (re-signing the on-behalf-of assertion so the leader
// re-authorizes as the original "admin" caller), and the leader commits the
// removal -- so the follower-originated remove succeeds end to end and the
// replica disappears from the leader's /peers.
func TestCluster_MembershipRemove_ForwardsToLeader(t *testing.T) {
	adminPorts, ca, spare := startThreeNodeClusterWithSpareSPIFFE(t, "pebble")
	shardID, extraReplicaID := spare.shardID, spare.replicaID
	leaderPort := waitForShardLeader(t, ca, adminPorts, shardID, 60*time.Second)

	var followerPort int
	for _, p := range adminPorts {
		if p != leaderPort {
			followerPort = p
			break
		}
	}
	if followerPort == 0 {
		t.Fatal("no follower admin port found in a 3-node cluster")
	}

	// See waitForSettledFollowerView's doc comment: wait for the follower's own
	// view of the shard's leadership to settle before routing a forwarded
	// request through it.
	waitForSettledShardFollower(t, ca, followerPort, shardID, 30*time.Second)

	// Setup: add spare directly against the LEADER.
	// This is not the behavior under test (that is
	// TestCluster_MembershipAdd_ForwardsToLeader's job) -- it only exists so
	// there is a real, currently-committed replica to remove without
	// touching any of the 3 real cluster members' quorum eligibility.
	addCode, addBody := httpMembershipAdd(t, ca, leaderPort, shardID, extraReplicaID, spare.raftAddr, spare.identity)
	if addCode != http.StatusOK {
		t.Fatalf("setup: POST /membership/add to leader (port %d): status %d, body %s, want 200",
			leaderPort, addCode, addBody)
	}
	peersAfterAdd := httpPeers(t, ca, leaderPort)
	if !membershipPeersContainsReplica(peersAfterAdd, shardID, extraReplicaID) {
		t.Fatalf("setup: leader /peers does not report extra replica_id=%d after add: %v", extraReplicaID, peersAfterAdd)
	}

	// Issue the remove against the FOLLOWER. A 500 here means the
	// leader-forward fix regressed for the remove path; a 200 means the
	// follower forwarded the request and the leader committed the removal.
	removeCode, removeBody := httpMembershipRemove(t, ca, followerPort, shardID, extraReplicaID)
	if removeCode != http.StatusOK {
		t.Fatalf("POST /membership/remove to follower (port %d): status %d, body %s, want 200 (forwarded to leader)",
			followerPort, removeCode, removeBody)
	}

	// Confirm the leader actually applied the removal.
	peersAfterRemove := httpPeers(t, ca, leaderPort)
	if membershipPeersContainsReplica(peersAfterRemove, shardID, extraReplicaID) {
		t.Fatalf("leader /peers still reports replica_id=%d after forwarded remove: %v", extraReplicaID, peersAfterRemove)
	}
}

// TestCluster_CeremonyInitialize_ForwardsToLeader is the node-parity
// regression guard (node-parity, owner ruling 2026-10-06): the admin-credential step of `qrdb init`
// (POST /v1/ceremony/initialize) must run on the system shard's leader
// (service.CeremonyServiceWithLeaderGate), and a follower refusing it with
// *service.AdminCredentialNotLeaderError must forward the identical request
// to the leader through the SAME tryForwardWrite/forwardToLeader machinery
// TestCluster_MembershipAdd_ForwardsToLeader already proves for
// /membership/add, rather than leaving the operator to retarget `qrdb init`
// at another node by hand.
//
// The request body is intentionally incomplete (no SO PIN, no admin
// credential path selected): what this test proves is not which ceremony
// error comes back, only that the follower's answer is the SAME one the
// leader gives directly, as every node-equal endpoint must be. Before the
// fix, the follower answered 503 (Unavailable) unconditionally, without
// ever reaching the ceremony core the leader actually runs.
func TestCluster_CeremonyInitialize_ForwardsToLeader(t *testing.T) {
	adminPorts, _, ca := startThreeNodeClusterSPIFFE(t, "pebble")
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	var followerPort int
	for _, p := range adminPorts {
		if p != leaderPort {
			followerPort = p
			break
		}
	}
	if followerPort == 0 {
		t.Fatal("no follower admin port found in a 3-node cluster")
	}
	waitForSettledFollowerView(t, ca, followerPort, 30*time.Second)

	const body = `{}`

	leaderCode, leaderBody := httpCeremonyInitialize(t, ca, leaderPort, body)
	if leaderCode == http.StatusServiceUnavailable {
		t.Fatalf("leader itself answered 503 for /v1/ceremony/initialize: %s -- test fixture assumption broken", leaderBody)
	}

	// Issued against the FOLLOWER. Before the fix this was unconditionally
	// 503 regardless of leaderCode; after it, the follower forwards and the
	// leader's own answer -- whatever ceremony refusal an empty body earns
	// -- comes back unchanged.
	followerCode, followerBody := httpCeremonyInitialize(t, ca, followerPort, body)
	if followerCode != leaderCode {
		t.Fatalf("POST /v1/ceremony/initialize to follower (port %d) = %d %q, want %d (same as leader, port %d): %q",
			followerPort, followerCode, followerBody, leaderCode, leaderPort, leaderBody)
	}
}

// membershipPeersContainsReplica reports whether the decoded /peers response
// lists replicaID as a peer of shardID.
func membershipPeersContainsReplica(peers map[string]interface{}, shardID, replicaID uint64) bool {
	shardsPeers, ok := peers["shards"].([]interface{})
	if !ok {
		return false
	}
	for _, raw := range shardsPeers {
		sp, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		sid, _ := sp["shard_id"].(float64)
		if uint64(sid) != shardID {
			continue
		}
		peerList, ok := sp["peers"].([]interface{})
		if !ok {
			continue
		}
		for _, pRaw := range peerList {
			p, ok := pRaw.(map[string]interface{})
			if !ok {
				continue
			}
			rid, _ := p["replica_id"].(float64)
			if uint64(rid) == replicaID {
				return true
			}
		}
	}
	return false
}

func TestCluster_SnapshotDataIntegrity(t *testing.T) {
	adminPorts, _, ca := startThreeNodeCluster(t, "pebble",
		"--snapshot-entries", "50",
		"--compaction-overhead", "5")
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	// Write 200 keys in multiple batches to trigger multiple snapshots.
	for batch := range 4 {
		for i := range 50 {
			key := fmt.Sprintf("batch%d/%04d", batch, i)
			httpPut(t, ca, leaderPort, key, []byte(fmt.Sprintf("b%d-v%d", batch, i)))
		}
	}

	// Verify all 200 keys are present across all nodes.
	for _, port := range adminPorts {
		var totalKeys int
		pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
			totalKeys = len(httpListTolerant(t, ca, port, "batch"))
			return totalKeys >= 200
		})
		if totalKeys < 200 {
			t.Fatalf("port %d: expected 200 keys, got %d", port, totalKeys)
		}
	}

	// Values at the batch boundaries read back exactly.
	if got := httpGet(t, ca, leaderPort, "batch0/0000"); !bytes.Equal(got, []byte("b0-v0")) {
		t.Errorf("batch0/0000: got %q, want %q", got, "b0-v0")
	}
	if got := httpGet(t, ca, leaderPort, "batch3/0049"); !bytes.Equal(got, []byte("b3-v49")) {
		t.Errorf("batch3/0049: got %q, want %q", got, "b3-v49")
	}
}

func TestCluster_FullRestart_DataSurvives(t *testing.T) {
	bin := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(ports)
	dataDirs := make([]string, 3)
	cmds := make([]*exec.Cmd, 3)

	// Generate node certs (reused across restarts).
	nodeCertPaths := make([]string, 3)
	nodeKeyPaths := make([]string, 3)
	for i := range 3 {
		nodeCertPaths[i], nodeKeyPaths[i] = ca.generateNodeCert(t)
	}

	// Phase 1: Start 3 nodes with pebble SM (durable).
	for i := range 3 {
		dataDir := t.TempDir()
		dataDirs[i] = dataDir

		args := []string{
			"start",
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--data-dir", dataDir,
			"--sm", "pebble",
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIdentitiesFlag(t, nodeCertPaths[:]),
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", nodeCertPaths[i],
			"--tls-key-file", nodeKeyPaths[i],
		}

		cmds[i] = startNode(t, bin, args, fmt.Sprintf("[node%d-R1] ", i+1))
	}

	bootstrapNodes(t, ca, adminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 30*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	// Phase 2: Write 100 KV pairs.
	for i := range 100 {
		key := fmt.Sprintf("persist/%04d", i)
		httpPut(t, ca, leaderPort, key, []byte(fmt.Sprintf("val-%d", i)))
	}

	// Verify all keys are readable on all nodes.
	for _, port := range adminPorts {
		var keys []string
		pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
			keys = httpListTolerant(t, ca, port, "persist/")
			return len(keys) == 100
		})
		if len(keys) != 100 {
			t.Fatalf("port %d: expected 100 keys, got %d", port, len(keys))
		}
	}

	// Phase 3: SIGTERM all 3 nodes for graceful shutdown.
	t.Log("stopping all nodes...")
	for i, cmd := range cmds {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("signal node %d: %v", i+1, err)
		}
	}
	for i, cmd := range cmds {
		_ = awaitNodeExit(t, cmd, nodeStopTimeout)
		t.Logf("node %d stopped", i+1)
	}

	// Phase 4: Restart all nodes with same data directories and ports.
	t.Log("restarting all nodes...")
	cmds2 := make([]*exec.Cmd, 3)
	for i := range 3 {
		args := []string{
			"start",
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--data-dir", dataDirs[i],
			"--sm", "pebble",
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIdentitiesFlag(t, nodeCertPaths[:]),
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", nodeCertPaths[i],
			"--tls-key-file", nodeKeyPaths[i],
		}

		cmds2[i] = startNode(t, bin, args, fmt.Sprintf("[node%d-R2] ", i+1))
	}

	// Phase 5: Unseal the restarted nodes and wait for all of them to become
	// healthy.
	waitForNodesSelfUnsealed(t, ca, adminPorts...)
	for i := range 3 {
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	leaderPort2 := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	// Phase 6: Verify all 100 keys are readable after restart using stale
	// reads. After a full cluster restart, the QUIC transport may take time
	// to stabilize before Raft consensus is operational. Stale reads go
	// directly to the local state machine (Pebble), verifying that data
	// survived the restart without depending on Raft coordination.
	for _, port := range adminPorts {
		var keys []string
		var lastDiag string
		client := mtlsHTTPClient(t, ca, 5*time.Second)
		pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
			url := fmt.Sprintf("https://127.0.0.1:%d/kv?prefix=persist/&consistency=eventual", port)
			resp, err := client.Get(url)
			if err != nil {
				lastDiag = fmt.Sprintf("conn error: %v", err)
				return false
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				lastDiag = fmt.Sprintf("status %d, body: %s", resp.StatusCode, body)
				return false
			}
			var result struct {
				Keys []string `json:"keys"`
			}
			if jsonErr := json.Unmarshal(body, &result); jsonErr == nil {
				keys = result.Keys
			}
			if len(keys) >= 100 {
				return true
			}
			lastDiag = fmt.Sprintf("got %d keys", len(keys))
			return false
		})
		if len(keys) < 100 {
			t.Fatalf("port %d after restart: expected 100 keys, got %d; last diagnostic: %s", port, len(keys), lastDiag)
		}
	}

	// Verify a specific value for data integrity using stale read.
	val := httpGetStale(t, ca, leaderPort2, "persist/0042")
	if !bytes.Equal(val, []byte("val-42")) {
		t.Errorf("persist/0042: got %q, want %q", val, "val-42")
	}

	// Check status is populated.
	status := httpStatus(t, ca, adminPorts[0])
	t.Logf("status after restart: %v", status)

	// Phase 7: Health should be OK on all nodes.
	for _, port := range adminPorts {
		code := httpHealth(t, ca.Pool, port)
		if code != http.StatusOK {
			t.Errorf("port %d: health=%d, want 200", port, code)
		}
	}

	t.Log("full restart with data persistence: PASS")
}

// TestCluster_ForwardedWriteSurvivesRestart is go-qrdb#591's B4 regression
// proof for a BYO-TLS cluster, NOT a self-issued one (go-qrdb#591's
// review corrected this comment, which previously claimed the opposite):
// nodeArgs below passes --tls-ca-file/--tls-cert-file/--tls-key-file for
// every node, generateTestCA's own operator-supplied CA, the documented
// shape of a deployment with no cluster CA KEY at all
// (lifecycle.Infra.NoClusterCAKey). For THAT shape,
// resolveTrustPoolClusterCA wraps the operator's own CA certificate in a
// clienttrust.StaticClusterCA, which has no ceremonyCA-style "resolves
// once, then goes nil after the first boot persists it" lifecycle to
// begin with -- the certificate is reloaded from the same file on every
// restart, identically.
//
// A genuinely self-issued-cluster counterpart (ClusterCAProv resolved
// through ceremony.NewProviderCA against the replicated store, crossing
// the ceremonyCA-goes-nil boundary B4 actually describes) needs a
// sequential join-token bootstrap -- the first node self-establishes Key
// A, then an admin mints a single-use join token per
// docs/clustering/cli.md for each remaining node, which joins via
// --bootstrap-join-url/--bootstrap-join-token-file -- rather than this
// test's "generate every cert up front, start all three at once" shape,
// and remains unwritten (go-qrdb#591's review, non-blocking, flagged
// rather than rushed). The self-issued branch's wiring fix itself is
// still covered precisely, at the unit level, by
// TestResolveTrustPoolClusterCA_* in cmd/qrdbd.
//
// This still boots a 3-node SPIFFE cluster (on-behalf forwarding requires
// a node-scoped SPIFFE SAN, which forward.ClusterPeer checks the
// certificate for), writes through the leader, restarts EVERY node, and
// then writes NEW data through a FOLLOWER -- which must forward the
// request to the leader via authenticateOnBehalf -- and expects success,
// exactly as TestCluster_MembershipAdd_ForwardsToLeader does for a
// membership change rather than an ordinary KV write: a regression guard
// that BYO-TLS forwarding keeps working across a restart, even though the
// specific B4 defect this was written against could not have manifested
// on this deployment shape.
func TestCluster_ForwardedWriteSurvivesRestart(t *testing.T) {
	bin := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(ports)
	dataDirs := make([]string, 3)
	cmds := make([]*exec.Cmd, 3)

	peerAdminURLs := make(map[string]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])
	}
	cfgPath := writePeerAdminURLConfig(t, peerAdminURLs)

	// Every certificate is issued before any node starts, with a
	// node-scoped SPIFFE SAN (#556): forward.ClusterPeer refuses to honor
	// an on-behalf assertion from a peer certificate that lacks one.
	nodeCertPaths := make([]string, 3)
	nodeKeyPaths := make([]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", ports[i])
		nodeCertPaths[i], nodeKeyPaths[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, clusterTestTrustDomain)
	}
	memberIDs := memberIdentitiesFlag(t, nodeCertPaths)

	nodeArgs := func(i int) []string {
		return []string{
			"start",
			"--config", cfgPath,
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--data-dir", dataDirs[i],
			"--sm", "pebble",
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", nodeCertPaths[i],
			"--tls-key-file", nodeKeyPaths[i],
		}
	}

	// First boot: fresh bootstrap, self-issued cluster CA.
	for i := range 3 {
		dataDirs[i] = t.TempDir()
		cmds[i] = startNode(t, bin, nodeArgs(i), fmt.Sprintf("[node%d-R1] ", i+1))
	}
	bootstrapNodes(t, ca, adminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)
	httpPut(t, ca, leaderPort, "before-restart", []byte("original"))

	// Stop all three nodes -- confirmClusterCAPersisted has already
	// deleted every node's local ca-key.pem cache by this point, since
	// each confirmed Key A durable in the replicated store during the
	// first boot above.
	for i, cmd := range cmds {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("signal node %d: %v", i+1, err)
		}
	}
	for _, cmd := range cmds {
		_ = awaitNodeExit(t, cmd, nodeStopTimeout)
	}

	// Restart all three nodes. ceremonyCAFromBundle resolves to nil on
	// every one of them now (no CAKeyPEM on disk): this is the exact B4
	// boundary.
	for i := range 3 {
		startNode(t, bin, nodeArgs(i), fmt.Sprintf("[node%d-R2] ", i+1))
	}
	waitForNodesSelfUnsealed(t, ca, adminPorts...)
	for i := range 3 {
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}
	leaderPort = waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	// Pre-restart data survived.
	if got := httpGet(t, ca, leaderPort, "before-restart"); !bytes.Equal(got, []byte("original")) {
		t.Fatalf("before-restart: got %q, want %q", got, "original")
	}

	var followerPort int
	for _, p := range adminPorts {
		if p != leaderPort {
			followerPort = p
			break
		}
	}
	if followerPort == 0 {
		t.Fatal("no follower admin port found in a 3-node cluster")
	}
	waitForSettledFollowerView(t, ca, followerPort, 30*time.Second)

	// An ordinary KV write issued against the FOLLOWER, after every node
	// in the cluster has restarted: quicraft's own client-side leader
	// redirection proposes it correctly regardless of ceremonyCA's
	// nil-ness, since that path never goes through
	// AuthMiddleware.authenticateOnBehalf at all -- confirmed directly
	// (go-qrdb#591's review follow-up): the request never reaches
	// tryForwardWrite/forwardToLeader on the follower, so it cannot
	// exercise authenticateOnBehalf's cluster-CA check, the actual B4
	// fix. It is kept here as a basic post-restart health check (the
	// cluster remains fully operational, forwarding or not), not as the
	// B4 regression proof.
	//
	// The operation that DOES go through authenticateOnBehalf is a
	// membership change (AdminService.AddMember's quicraft.NotLeaderError
	// triggers tryForwardWrite/forwardToLeader, which re-signs the
	// on-behalf-of assertion so the leader re-authorizes as the original
	// "admin" caller -- see TestCluster_MembershipAdd_ForwardsToLeader).
	// That path is covered by TestCluster_MembershipAdd_ForwardsToLeader and
	// _MembershipRemove_ForwardsToLeader, which run against a live spare
	// node; B4's wiring fix itself is covered precisely by cmd/qrdbd's own
	// TestResolveTrustPoolClusterCA_* unit tests, which exercise
	// resolveTrustPoolClusterCA (the exact function the on-behalf
	// cluster-CA check depends on) directly.
	httpPut(t, ca, followerPort, "forwarded-after-restart", []byte("forwarded-value"))
	if got := httpGet(t, ca, leaderPort, "forwarded-after-restart"); !bytes.Equal(got, []byte("forwarded-value")) {
		t.Fatalf("forwarded-after-restart (read from leader): got %q, want %q", got, "forwarded-value")
	}
}

func TestCluster_PebbleSingleNode(t *testing.T) {
	adminPort, ca := startSingleNode(t, "pebble")

	// Basic CRUD with pebble SM.
	httpPut(t, ca, adminPort, "pebble/key1", []byte("value1"))
	val := httpGet(t, ca, adminPort, "pebble/key1")
	if !bytes.Equal(val, []byte("value1")) {
		t.Fatalf("pebble GET: got %q, want %q", val, "value1")
	}

	httpDelete(t, ca, adminPort, "pebble/key1")
	status := httpGetStatus(t, ca, adminPort, "pebble/key1")
	if status != http.StatusNotFound {
		t.Fatalf("pebble GET after DELETE: got %d, want 404", status)
	}
}

// TestCluster_MVCCSingleNode replaces what was TestCluster_ConcurrentSingleNode:
// "concurrent" has no MVCC/transaction subsystem, so go-qrdb#555's boot-time
// capability probe now refuses it at first boot before any CRUD could run at
// all (see TestCLI_Start_UnsupportedStateMachineFailsClosed in admin_test.go
// for that behavior). Giving "concurrent" a real transaction plane is tracked
// separately as #136; until then, "mvcc" is this matrix's third working SM
// alongside "pebble" above.
func TestCluster_MVCCSingleNode(t *testing.T) {
	adminPort, ca := startSingleNode(t, "mvcc")

	// Basic CRUD with the mvcc SM.
	httpPut(t, ca, adminPort, "mvcc/key1", []byte("value1"))
	val := httpGet(t, ca, adminPort, "mvcc/key1")
	if !bytes.Equal(val, []byte("value1")) {
		t.Fatalf("mvcc GET: got %q, want %q", val, "value1")
	}

	httpPut(t, ca, adminPort, "mvcc/key2", []byte("value2"))
	keys := httpList(t, ca, adminPort, "mvcc/")
	if len(keys) != 2 {
		t.Fatalf("mvcc list: got %d keys, want 2: %v", len(keys), keys)
	}
}

// TestCluster_MembershipAdd_RefusedWithoutAdvertisement is the companion of
// TestCluster_MembershipAdd_ForwardsToLeader: the phantom node publishes no
// advertisement, so release admission refuses to add it to the system shard
// (*featuregate.UnannouncedCandidateError: no live advertisement announces
// its release; enroll the node first) before any feature is compared. The
// refusal must be the same whichever node the add reaches -- the
// follower forwards it and relays the leader's answer -- and nothing changes.
func TestCluster_MembershipAdd_RefusedWithoutAdvertisement(t *testing.T) {
	adminPorts, _, ca := startThreeNodeClusterSPIFFE(t, "pebble")
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	var followerPort int
	for _, p := range adminPorts {
		if p != leaderPort {
			followerPort = p
			break
		}
	}
	if followerPort == 0 {
		t.Fatal("no follower admin port found in a 3-node cluster")
	}
	waitForSettledFollowerView(t, ca, followerPort, 30*time.Second)
	shardID, newReplicaID := nextReplicaID(t, ca, leaderPort)

	// Poll until the leader's gate answers: it refuses a system-shard
	// replica on a node with no advertisement with 409.
	var leaderCode int
	var leaderBody string
	pollUntil(60*time.Second, 500*time.Millisecond, func() bool {
		leaderCode, leaderBody = httpMembershipAdd(t, ca, leaderPort, shardID, newReplicaID, "127.0.0.1:1", ca.newMemberIdentity(t))
		if leaderCode == http.StatusOK {
			t.Fatalf("the leader added a replica on a node with no feature advertisement: %s", leaderBody)
		}
		return leaderCode == http.StatusConflict
	})
	if leaderCode != http.StatusConflict {
		t.Fatalf("leader: status %d, body %s, want 409", leaderCode, leaderBody)
	}
	for _, want := range []string{"127.0.0.1:1", "advertisement", "announces its release", "enrollment"} {
		if !strings.Contains(leaderBody, want) {
			t.Fatalf("leader refusal %s does not name %q", leaderBody, want)
		}
	}

	followerCode, followerBody := httpMembershipAdd(t, ca, followerPort, shardID, newReplicaID, "127.0.0.1:1", ca.newMemberIdentity(t))
	if followerCode != leaderCode || followerBody != leaderBody {
		t.Fatalf("follower answered %d %s, leader %d %s: the refusal must be the same on every node",
			followerCode, followerBody, leaderCode, leaderBody)
	}
	if membershipPeersContainsReplica(httpPeers(t, ca, leaderPort), shardID, newReplicaID) {
		t.Fatalf("replica %d was added despite the refusal", newReplicaID)
	}
}
