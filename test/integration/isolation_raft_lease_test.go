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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// TestIsolationRaft_LinearizableReadAfterLeaderChange proves that a
// linearizable read of a database with its own Raft group never returns a
// value a newer leader has overwritten, with lease_read on and off. The
// group's leader is stopped with SIGSTOP right after a linearizable read, so
// it resumes holding acknowledgements from before the pause; meanwhile the
// other two nodes elect a leader and overwrite the key, and clients wait on
// the stopped node to read it the moment it resumes.
func TestIsolationRaft_LinearizableReadAfterLeaderChange(t *testing.T) {
	bin := buildBinary(t)
	for _, leaseRead := range []bool{true, false} {
		t.Run(fmt.Sprintf("lease_read=%v", leaseRead), func(t *testing.T) {
			c := startIsolationRaftCluster(t, []string{bin, bin, bin}, fmt.Sprintf("--lease-read=%v", leaseRead))
			d := createDedicatedDatabase(t, c)
			client := d.newClient()

			const key = "lease-probe"
			old, term := d.leader(t, []int{0, 1, 2}, 0)
			d.putAcked(t, client, old, key, "before")
			// The read shows the value is there and leaves a lease, when
			// there is one, freshly held.
			if got, err := d.readLinearizable(client, old, key); err != nil || got != "before" {
				t.Fatalf("read through leader node %d = %q, %v; want before", old+1, got, err)
			}

			d.nodes.signal(t, old, syscall.SIGSTOP)
			next, nextTerm := d.leader(t, d.nodes.others(old), term)
			d.putAcked(t, client, next, key, "after")
			overwritten := time.Now()
			t.Logf("node %d led term %d; node %d leads term %d and overwrote the key", old+1, term, next+1, nextTerm)

			// A stopped process's kernel still accepts connections, so a
			// reader that has dialed is waiting on the old leader.
			probe := startLeaseReaders(t, d.newClient, func(r *http.Client) (string, error) {
				return d.readLinearizable(r, old, key)
			})
			if !pollUntil(faultWriteTimeout, faultPollInterval, func() bool { return probe.dialed.Load() >= leaseReaders }) {
				t.Fatalf("%d of %d readers dialed stopped node %d", probe.dialed.Load(), leaseReaders, old+1)
			}
			d.nodes.signal(t, old, syscall.SIGCONT)

			// The old leader serves the new value once it follows again; the
			// readers keep reading until then.
			var got string
			var err error
			recovered := pollUntil(faultRecoveryTimeout, faultPollInterval, func() bool {
				got, err = d.readLinearizable(client, old, key)
				return err == nil
			})
			reads := probe.stop()
			if !recovered || got != "after" {
				t.Errorf("node %d answers %q, %v after it resumed; want after", old+1, got, err)
			}
			served := 0
			for _, r := range reads {
				if r.err != nil {
					continue
				}
				served++
				if r.value != "after" {
					t.Errorf("STALE READ: node %d served %q, called %v after the overwrite was acknowledged", old+1, r.value, r.call.Sub(overwritten))
				}
			}
			t.Logf("%d reads through node %d, %d served", len(reads), old+1, served)
		})
	}
}

// dedicatedDatabase is a database with its own three-replica Raft group in
// an iraftCluster, and a client of the tenant that owns it.
type dedicatedDatabase struct {
	// nodes gives the cluster's daemons the fault helpers of faultCluster.
	nodes     *faultCluster
	shardID   uint64
	newClient func() *http.Client
}

// createDedicatedDatabase creates the raft-isolated tenant iraftTenantID, a
// user of it that may read and write, and its database iraftDBName.
func createDedicatedDatabase(t *testing.T, c *iraftCluster) *dedicatedDatabase {
	t.Helper()
	adminKeyPEM, body, status := createRaftTenant(t, c.sysClient, c.leaderPort, iraftTenantID, "Test Tenant 1")
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create tenant: status %d, body: %s", status, body)
	}
	admin := raftTenantAdminClient(t, c.ca, adminKeyPEM, body)
	admin = seatTenantProvisioner(t, c.ca, c.leaderPort, iraftTenantID, admin, false)
	body, status = iraftAPIPost(t, admin, fmt.Sprintf("https://127.0.0.1:%d/roles", c.leaderPort), map[string]any{
		"name":        "db-user",
		"tenant_id":   iraftTenantID,
		"permissions": []string{"databases:create", "databases:create_raft", "databases:read", "kv:put", "kv:get"},
	})
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create role: status %d, body: %s", status, body)
	}
	var role struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &role); err != nil || role.ID == "" {
		t.Fatalf("create role: no role ID (%v) in %s", err, body)
	}
	certPath, keyPath := c.ca.generateClientCertForTenant(t, iraftTenantID)
	createBoundUser(t, admin, c.leaderPort, map[string]any{
		"username":  "admin", // the certificate's common name
		"email":     "admin@" + iraftTenantID + ".example.com",
		"tenant_id": iraftTenantID,
		"role_ids":  []string{role.ID},
	}, certPath)

	d := &dedicatedDatabase{
		nodes: &faultCluster{ca: c.ca, status: mtlsHTTPClient(t, c.ca, 2*time.Second)},
		newClient: func() *http.Client {
			return mtlsHTTPClientFromFiles(t, c.ca, certPath, keyPath, faultWriteTimeout)
		},
	}
	for i, cmd := range c.cmds {
		d.nodes.nodes = append(d.nodes.nodes, &faultNode{replicaID: uint64(i + 1), adminPort: c.adminPorts[i], cmd: cmd})
	}

	client := mtlsHTTPClientFromFiles(t, c.ca, certPath, keyPath, 15*time.Second)
	body, status = iraftAPIPost(t, client, fmt.Sprintf("https://127.0.0.1:%d/v1/databases", c.leaderPort),
		map[string]any{"name": iraftDBName, "backend": "pebble", "replicas": 3})
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create database: status %d, body: %s", status, body)
	}
	var info struct {
		ShardID uint64 `json:"shardId"`
	}
	pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
		body, status = iraftAPIGetTolerant(t, client, fmt.Sprintf("https://127.0.0.1:%d/v1/databases/%s", c.leaderPort, iraftDBName))
		return status == http.StatusOK
	})
	if err := json.Unmarshal(body, &info); err != nil || info.ShardID == 0 {
		t.Fatalf("get database: status %d, no shard ID (%v) in %s", status, err, body)
	}
	d.shardID = info.ShardID

	// The leader change needs all three replicas running.
	for i := range d.nodes.nodes {
		var lastErr error
		if !pollUntil(120*time.Second, 200*time.Millisecond, func() bool {
			_, lastErr = d.shard(i)
			return lastErr == nil
		}) {
			t.Fatalf("shard %d did not start on node %d: %v", d.shardID, i+1, lastErr)
		}
	}
	return d
}

// shard returns node i's status of the database's Raft group.
func (d *dedicatedDatabase) shard(i int) (faultShard, error) {
	shards, err := d.nodes.shards(i)
	if err != nil {
		return faultShard{}, err
	}
	for _, s := range shards {
		if s.ShardID == d.shardID {
			return s, nil
		}
	}
	return faultShard{}, &faultStatusError{Port: d.nodes.nodes[i].adminPort, Code: http.StatusOK, Body: "no such shard"}
}

// leader waits for a node among those given that leads the database's Raft
// group in a term after afterTerm, and returns it and its term.
func (d *dedicatedDatabase) leader(t *testing.T, among []int, afterTerm uint64) (int, uint64) {
	t.Helper()
	leader, term := -1, uint64(0)
	if !pollUntil(faultRecoveryTimeout, faultPollInterval, func() bool {
		for _, i := range among {
			if s, err := d.shard(i); err == nil && s.IsLeader && s.Term > afterTerm {
				leader, term = i, s.Term
				return true
			}
		}
		return false
	}) {
		t.Fatalf("no leader of shard %d in a term after %d within %v", d.shardID, afterTerm, faultRecoveryTimeout)
	}
	return leader, term
}

// putAcked writes key through node i until the write is acknowledged.
func (d *dedicatedDatabase) putAcked(t *testing.T, client *http.Client, i int, key, value string) {
	t.Helper()
	port := d.nodes.nodes[i].adminPort
	var status int
	var err error
	if !pollUntil(faultRecoveryTimeout, faultPollInterval, func() bool {
		status, err = dbScopedPutTolerant(t, client, port, iraftDBName, key, []byte(value))
		return err == nil && status == http.StatusNoContent
	}) {
		t.Fatalf("write %s through node %d not acknowledged: status %d, %v", key, i+1, status, err)
	}
}

// readLinearizable reads key of the database through node i at the
// linearizable level.
func (d *dedicatedDatabase) readLinearizable(client *http.Client, i int, key string) (string, error) {
	port := d.nodes.nodes[i].adminPort
	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("https://127.0.0.1:%d/kv/%s?consistency=linearizable", port, url.PathEscape(key)), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("X-QRDB-Database", iraftDBName)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", &faultStatusError{Port: port, Code: resp.StatusCode, Body: string(body)}
	}
	return string(body), nil
}
