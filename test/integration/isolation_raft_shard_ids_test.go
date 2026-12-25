// Copyright 2026 Jeremy Hahn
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

// Cluster-wide shard IDs on three real qrdbd nodes.
//
// Every node's shard allocator used to start at the same value and move past
// only the IDs that node had issued, so databases created through DIFFERENT
// nodes were handed the same shard ID, and a name dropped through one node and
// created again through another could get the dropped incarnation's ID back.
// Each database here is created through the node named in its row, never
// through a forwarding leader: a create runs on the node that receives it.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"
)

const (
	shardIDsTrustDomain = "qrdb.cluster"
	shardIDsTenantID    = "shard-ids-t1"
	shardIDsPassphrase  = "integration-test-shard-ids-barrier-secret"
)

// shardIDsCluster is a running three-node cluster with one raft tenant and a
// client authenticated as that tenant's database administrator.
type shardIDsCluster struct {
	adminPorts []int
	tenant     *http.Client
	// anchorShard is the shard issued to the database every node hosts.
	anchorShard uint64
}

// startShardIDsCluster starts and unseals three nodes, creates the raft
// tenant, and returns the tenant's client. It follows the bring-up of the
// other isolation_raft suites.
func startShardIDsCluster(t *testing.T) *shardIDsCluster {
	t.Helper()
	bin := buildBinary(t)
	ca := generateTestCA(t)

	raftPorts := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(raftPorts)

	nodeCerts := make([]string, 3)
	nodeKeys := make([]string, 3)
	peerAdminURLs := make(map[string]string, 3)
	for i := range 3 {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		nodeCerts[i], nodeKeys[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, shardIDsTrustDomain)
		peerAdminURLs[raftAddr] = fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])
	}

	dataDirs := make([]string, 3)
	for i := range 3 {
		dataDirs[i] = t.TempDir()
		configPath := writeIsolationRaftConfig(t, t.TempDir(), peerAdminURLs)
		cmd := spawnNode(t, bin, []string{
			"start",
			"--config", configPath,
			"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
			"--data-dir", dataDirs[i],
			"--sm", "pebble",
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIdentitiesFlag(t, nodeCerts),
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--cluster-trust-domain", shardIDsTrustDomain,
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", nodeCerts[i],
			"--tls-key-file", nodeKeys[i],
		}, &logWriter{t: t, prefix: fmt.Sprintf("[shard-ids-node%d] ", i+1)})
		t.Cleanup(func() {
			killNode(t, cmd)
		})
	}

	var wg sync.WaitGroup
	wg.Add(3)
	for i := range 3 {
		go func(idx int) {
			defer wg.Done()
			waitForBarrierStatusReachable(t, ca, adminPorts[idx], 90*time.Second)
			initAndUnsealBarrier(t, ca, adminPorts[idx], shardIDsPassphrase)
		}(i)
	}
	wg.Wait()
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	sys := mtlsHTTPClient(t, ca, 15*time.Second)
	createVolumePoolREST(t, sys, leaderPort, "default")
	waitForVolumePoolReady(t, sys, leaderPort, "default", len(dataDirs), 60*time.Second)
	adminKeyPEM, tBody, tStatus := createRaftTenant(t, sys, leaderPort, shardIDsTenantID, "Shard IDs Test Tenant")
	if tStatus != http.StatusCreated && tStatus != http.StatusOK {
		t.Fatalf("create tenant: status %d", tStatus)
	}

	// The system tenant can no longer provision records inside another
	// tenant's IAM at all (owner ruling, 2026-10-01), so this authenticates
	// as the tenant's own onboarded admin; its built-in Admin role lets it seat a second account with
	// Admin and Operator (seatTenantProvisioner), which creates the role
	// from what it holds (the grant rule, go-qrdb#1278).
	raftAdminClient := raftTenantAdminClient(t, ca, adminKeyPEM, tBody)
	raftAdminClient = seatTenantProvisioner(t, ca, leaderPort, shardIDsTenantID, raftAdminClient, false)
	roleBody, st := iraftAPIPost(t, raftAdminClient, fmt.Sprintf("https://127.0.0.1:%d/roles", leaderPort),
		map[string]interface{}{
			"name": "db-admin", "tenant_id": shardIDsTenantID,
			"permissions": []string{
				"databases:create", "databases:create_raft", "databases:read",
				"databases:list", "databases:delete",
			},
		})
	if st != http.StatusCreated && st != http.StatusOK {
		t.Fatalf("create role: status %d, body %s", st, roleBody)
	}
	var role struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(roleBody, &role); err != nil || role.ID == "" {
		t.Fatalf("decode role id: %s", roleBody)
	}
	certPath, keyPath := ca.generateClientCertForTenant(t, shardIDsTenantID)
	createBoundUser(t, raftAdminClient, leaderPort,
		map[string]interface{}{
			"username": "admin", "email": "admin@" + shardIDsTenantID + ".example.com",
			"tenant_id": shardIDsTenantID, "role_ids": []string{role.ID},
		}, certPath)
	c := &shardIDsCluster{
		adminPorts: adminPorts,
		tenant:     mtlsHTTPClientFromFiles(t, ca, certPath, keyPath, 30*time.Second),
	}

	// A raft tenant's key reaches a node only when placement assigns that
	// node one of the tenant's replicas; until then the node cannot read the
	// tenant's identity records and answers "sealed". Placing one database on
	// all three nodes is what lets the tests below create through any node.
	c.anchorShard = c.createDatabase(t, fmt.Sprintf("https://127.0.0.1:%d/v1/databases", leaderPort),
		"create anchor database", "sid-anchor", 3)
	for node := range adminPorts {
		c.waitForTenantOn(t, node)
	}
	return c
}

// waitForTenantOn waits until the node at index node authenticates the
// tenant: its key has arrived and the tenant's identity records are readable.
func (c *shardIDsCluster) waitForTenantOn(t *testing.T, node int) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/v1/databases/list", c.adminPorts[node])
	var body []byte
	var st int
	var err error
	if !pollUntil(120*time.Second, 500*time.Millisecond, func() bool {
		body, st, err = c.do(http.MethodGet, url, nil)
		if err != nil {
			return false
		}
		if st != http.StatusOK && st != http.StatusServiceUnavailable {
			t.Fatalf("tenant not served by node %d: status %d, body %s", node+1, st, body)
		}
		return st == http.StatusOK
	}) {
		t.Fatalf("tenant not served by node %d: status %d, body %s, last error %v", node+1, st, body, err)
	}
}

// do sends one request as the tenant and returns the answer. A transport
// error -- most often the client's timeout on a node slowed by a loaded
// runner -- is returned rather than failing the test, so each caller can
// retry it within its own deadline (go-qrdb#2447).
func (c *shardIDsCluster) do(method, url string, payload any) ([]byte, int, error) {
	var reqBody io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, 0, fmt.Errorf("marshal %s %s: %w", method, url, err)
		}
		reqBody = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, reqBody)
	if err != nil {
		return nil, 0, fmt.Errorf("build %s %s: %w", method, url, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.tenant.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("%s %s: %w", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, 0, fmt.Errorf("read %s %s answer: %w", method, url, err)
	}
	return body, resp.StatusCode, nil
}

// createThrough creates a single-replica raft database through the node at
// index node and returns the shard ID the create response reports. The
// tenant's IAM can lag a node that only just joined the tenant, so a
// retryable refusal is retried; any other refusal fails the test.
func (c *shardIDsCluster) createThrough(t *testing.T, node int, name string) uint64 {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/v1/databases", c.adminPorts[node])
	return c.createDatabase(t, url, fmt.Sprintf("create %s through node %d", name, node+1), name, 1)
}

// createDatabase creates the named database through url and returns its
// shard ID. Placement answers 503 while fewer nodes than replicas are
// admissible -- a peer's feature advertisement or volume-pool report has
// lapsed and not yet been re-published -- so a 503 is retried, and so is a
// request the client timed out on a loaded runner; both are bounded by a
// deadline. A 409 after either is the earlier attempt's create, read back.
// Any other status, or a retry past the deadline, fails with the last status
// and body the node returned (go-qrdb#2447).
func (c *shardIDsCluster) createDatabase(t *testing.T, url, what, name string, replicas int) uint64 {
	t.Helper()
	var body []byte
	var st int
	var err error
	// ambiguous records that an earlier attempt may have created the
	// database without the test seeing the answer: its request timed out, or
	// the node answered 503 after the create had gone through. A 409 that
	// follows one is that create, read back; a 409 on the first attempt
	// is a real conflict and fails (go-qrdb#2447).
	ambiguous := false
	if !pollUntil(90*time.Second, 500*time.Millisecond, func() bool {
		body, st, err = c.do(http.MethodPost, url, map[string]interface{}{
			"name": name, "backend": "pebble", "replicas": replicas,
		})
		switch {
		case err != nil, st == http.StatusServiceUnavailable:
			ambiguous = true
			return false
		case st == http.StatusConflict && ambiguous:
			body, st, err = c.do(http.MethodGet, url+"/"+name, nil)
			return err == nil && st == http.StatusOK
		case st != http.StatusCreated && st != http.StatusOK:
			t.Fatalf("%s: status %d, body %s", what, st, body)
		}
		return true
	}) {
		t.Fatalf("%s: status %d, body %s, last error %v", what, st, body, err)
	}
	var info struct {
		ShardID uint64 `json:"shardId"`
	}
	if err := json.Unmarshal(body, &info); err != nil || info.ShardID == 0 {
		t.Fatalf("%s: no shard ID in %s", what, body)
	}
	return info.ShardID
}

// placedShardID reads the database's shard ID back through the node at index
// node. The read is refreshed from the replicated placement table
// (DatabaseService.GetForTenant), so it reports what placement recorded rather
// than what the create returned. The database catalog is node-local, so the
// node must be the one that created the database.
func (c *shardIDsCluster) placedShardID(t *testing.T, node int, name string) uint64 {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/v1/databases/%s", c.adminPorts[node], name)
	var body []byte
	var st int
	var err error
	if !pollUntil(60*time.Second, 500*time.Millisecond, func() bool {
		body, st, err = c.do(http.MethodGet, url, nil)
		return err == nil && st == http.StatusOK
	}) {
		t.Fatalf("read %s through node %d: status %d, body %s, last error %v", name, node+1, st, body, err)
	}
	var info struct {
		ShardID uint64 `json:"shardId"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		t.Fatalf("decode %s: %v (%s)", name, err, body)
	}
	return info.ShardID
}

// dropThrough drops the database through the node at index node.
func (c *shardIDsCluster) dropThrough(t *testing.T, node int, name string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/v1/databases/%s", c.adminPorts[node], name)
	var body []byte
	var st int
	var err error
	// As in createDatabase: a 404 after an attempt whose answer was lost is
	// that attempt's drop, done.
	ambiguous := false
	if !pollUntil(90*time.Second, 500*time.Millisecond, func() bool {
		body, st, err = c.do(http.MethodDelete, url, nil)
		switch {
		case err != nil, st == http.StatusServiceUnavailable:
			ambiguous = true
			return false
		case st == http.StatusNotFound && ambiguous:
			return true
		case st != http.StatusNoContent && st != http.StatusOK:
			t.Fatalf("drop %s through node %d: status %d, body %s", name, node+1, st, body)
		}
		return true
	}) {
		t.Fatalf("drop %s through node %d: status %d, body %s, last error %v", name, node+1, st, body, err)
	}
}

func TestIsolationRaft_ShardIDs_UniqueAcrossNodes(t *testing.T) {
	c := startShardIDsCluster(t)

	names := []string{"sid-one", "sid-two", "sid-three"}
	// The anchor database holds a shard too; no later create may reuse it.
	seen := map[uint64]string{c.anchorShard: "sid-anchor"}
	for node, name := range names {
		id := c.createThrough(t, node, name)
		if prev, dup := seen[id]; dup {
			t.Fatalf("shard ID %d issued to %q (node %d) and to %q: shard IDs are unique per node only",
				id, name, node+1, prev)
		}
		seen[id] = name
		t.Logf("%s created through node %d on shard %d", name, node+1, id)
	}

	// Placement holds the same answer for each.
	for node, name := range names {
		got := c.placedShardID(t, node, name)
		if seen[got] != name {
			t.Fatalf("%s: placement reports shard %d, which was issued to %q", name, got, seen[got])
		}
	}
}

func TestIsolationRaft_ShardIDs_DroppedIDNotReusedThroughAnotherNode(t *testing.T) {
	c := startShardIDsCluster(t)
	const name = "sid-recreated"

	first := c.createThrough(t, 0, name)
	c.dropThrough(t, 0, name)
	second := c.createThrough(t, 1, name)
	if second == first {
		t.Fatalf("%s created again through node 2 got the dropped incarnation's shard %d", name, first)
	}
	if got := c.placedShardID(t, 1, name); got != second {
		t.Fatalf("placement reports shard %d for the new incarnation, create reported %d", got, second)
	}
	t.Logf("%s: dropped shard %d, new incarnation on shard %d", name, first, second)
}
