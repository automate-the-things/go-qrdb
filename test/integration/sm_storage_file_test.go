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

// sm_storage_file_test.go is the run-modes phase-5 acceptance: a raft
// single-node daemon whose state machine runs over the FILE storage
// backend (raft.sm_storage: file with the storage-generic "disk" SM)
// serves standard operations and SURVIVES A RESTART — the durability
// contract the file backend's atomic writes and commit journal exist for.
package integration_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// startSMFileNode boots (or reboots, over the same dataDir and ports) a
// single-node raft daemon with --sm disk --sm-storage file, REST only,
// auth disabled — the minimal fixture for the storage-seam acceptance.
func startSMFileNode(t *testing.T, bin string, dataDir string, raftPort, restPort, grpcPort int, ca *testCA) *exec.Cmd {
	t.Helper()
	args := []string{
		"start",
		"--listen", fmt.Sprintf("0.0.0.0:%d", raftPort),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPort),
		"--data-dir", dataDir,
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", raftPort),
		"--shard-id", "1",
		"--replica-id", "1",
		"--admin-port", fmt.Sprintf("%d", restPort),
		"--grpc-port", fmt.Sprintf("%d", grpcPort),
		"--auth-enabled=false",
		"--enable-rest",
		"--sm", "disk",
		"--sm-storage", "file",
	}
	args = append(args, ca.tlsFlags(t)...)
	cmd := startNode(t, bin, args, "[sm-storage=file] ")
	waitForAdmin(t, ca.Pool, restPort, 90*time.Second)
	return cmd
}

// TestRaftSMOverFileStorage_ServesAndSurvivesRestart writes through a
// disk-SM-over-file-storage raft node, kills it, reboots it on the same
// data directory, and requires the data back — proving the sm_storage
// seam end to end (registry factory path, DiskAdapter applied-index
// persistence, and the file backend's durable writes).
func TestRaftSMOverFileStorage_ServesAndSurvivesRestart(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()

	raftPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 2)
	restPort, grpcPort := tcpPorts[0], tcpPorts[1]

	cliArgs := func(rest int) []string {
		return []string{
			"--server", fmt.Sprintf("https://127.0.0.1:%d", rest),
			"--ca-file", ca.CertPath,
			"--timeout", "20s",
		}
	}

	// First life: write.
	cmd := startSMFileNode(t, bin, dataDir, raftPort, restPort, grpcPort, ca)

	putArgs := append(cliArgs(restPort), "kv", "put", "sm-file-survivor", "v-durable")
	var out string
	var err error
	pollUntil(60*time.Second, 300*time.Millisecond, func() bool {
		out, err = runCLI(t, cli, putArgs...)
		return err == nil
	})
	if err != nil {
		t.Fatalf("kv put never succeeded: %v\n%s", err, out)
	}

	// Kill hard (no graceful shutdown): the durability contract must not
	// depend on a clean exit.
	killNode(t, cmd)

	// Second life: same data dir, same ports.
	startSMFileNode(t, bin, dataDir, raftPort, restPort, grpcPort, ca)

	getArgs := append(cliArgs(restPort), "kv", "get", "sm-file-survivor")
	if pollUntil(60*time.Second, 300*time.Millisecond, func() bool {
		out, err = runCLI(t, cli, getArgs...)
		return err == nil && strings.Contains(out, "v-durable")
	}) {
		return
	}
	t.Fatalf("value did not survive the restart: err=%v out=%s", err, out)
}

// TestRaftSMOverFileStorage_SealedLeavesNoPlaintextOnDisk is the at-rest
// acceptance for file replica storage: a sealed 3-node raft group running
// --sm disk --sm-storage file applies a write on every replica, and no file
// under any replica's state machine directory holds the key or the value in
// the clear -- each replica's record files go through the barrier's
// encrypting filesystem exactly as a standalone file store's do.
func TestRaftSMOverFileStorage_SealedLeavesNoPlaintextOnDisk(t *testing.T) {
	const (
		key   = "sealed-sm-file-sentinel-key"
		value = "sealed-sm-file-sentinel-value"
	)
	adminPorts, dataDirs, ca := startThreeNodeCluster(t, "disk", "--sm-storage", "file")
	leader := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	httpPut(t, ca, leader, key, []byte(value))

	client := mtlsHTTPClient(t, ca, 10*time.Second)
	for i, port := range adminPorts {
		awaitLocalValue(t, client, port, key, value, 60*time.Second)

		smDir := filepath.Join(dataDirs[i], "sm")
		files, leaks := scanForPlaintext(t, smDir, key, value)
		for _, leak := range leaks {
			t.Errorf("node %d: %s", i+1, leak)
		}
		if files == 0 {
			t.Fatalf("node %d: no replica storage under %s", i+1, smDir)
		}
	}
}

// scanForPlaintext reads every file under dir, which a running node is still
// writing, and reports each one that holds any of plain in the clear. The node
// writes a journal to a temporary file and renames it into place, so a file
// listed by the walk can be gone by the time it is read. Its bytes then live
// under a name the walk may already have passed, so skipping it would leave
// them unread: the whole scan runs again instead, and only a pass that read
// every file it listed counts.
func scanForPlaintext(t *testing.T, dir string, plain ...string) (int, []string) {
	t.Helper()
	const attempts = 20
	for attempt := 1; ; attempt++ {
		files := 0
		var leaks []string
		err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil || d.IsDir() {
				return walkErr
			}
			files++
			// #nosec G304 -- the tree walked is this test's own t.TempDir().
			body, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			for _, s := range plain {
				if bytes.Contains(body, []byte(s)) {
					leaks = append(leaks, fmt.Sprintf("%s holds %q in the clear", p, s))
				}
			}
			return nil
		})
		if err == nil {
			return files, leaks
		}
		if !errors.Is(err, fs.ErrNotExist) || attempt == attempts {
			t.Fatalf("walk %s: %v", dir, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// awaitLocalValue polls the node's own state machine (consistency=eventual),
// which answers only once that replica has applied the write, until it holds
// want or the timeout passes.
func awaitLocalValue(t *testing.T, client *http.Client, port int, key, want string, timeout time.Duration) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/kv/%s?consistency=eventual", port, key)
	var last string
	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		resp, err := client.Get(url)
		if err != nil {
			last = err.Error()
			return false
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err == nil && resp.StatusCode == http.StatusOK && string(body) == want {
			return true
		}
		last = fmt.Sprintf("status %d, body %q, err %v", resp.StatusCode, body, err)
		return false
	}) {
		return
	}
	t.Fatalf("port %d: %s never read %q: %s", port, key, want, last)
}

// TestRaftSMOverFileStorage_PrefixKeyPairSurvivesEitherOrder is the
// end-to-end acceptance for go-qrdb#592: a disk-SM-over-file-storage raft
// node used to kill the shard on an ordinary pair of client writes -- a key
// and a key for which it is a '/' prefix, in either order -- because the
// file backend's key-to-path mapping collided the second write with the
// first's own directory. `SM.Apply` returning that storage error is fatal
// to go-quicraft: `lastApplied` stops advancing on the replica and every
// later linearizable read stalls, which is why this runs through the real
// daemon and CLI rather than only at the state-machine level -- it is the
// shard staying responsive afterward that the unit-level tests cannot
// observe. Both orders must leave the shard able to serve a `kv get` for
// EVERY key this test writes, including ones proposed after the pair.
func TestRaftSMOverFileStorage_PrefixKeyPairSurvivesEitherOrder(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()

	raftPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 2)
	restPort, grpcPort := tcpPorts[0], tcpPorts[1]

	startSMFileNode(t, bin, dataDir, raftPort, restPort, grpcPort, ca)

	cliArgs := func(args ...string) []string {
		base := []string{
			"--server", fmt.Sprintf("https://127.0.0.1:%d", restPort),
			"--ca-file", ca.CertPath,
			"--timeout", "20s",
		}
		return append(base, args...)
	}

	put := func(key, value string) {
		t.Helper()
		var out string
		var err error
		if pollUntil(60*time.Second, 300*time.Millisecond, func() bool {
			out, err = runCLI(t, cli, cliArgs("kv", "put", key, value)...)
			return err == nil
		}) {
			return
		}
		t.Fatalf("kv put %s=%s never succeeded (this is the circuit-breaker trip "+
			"go-qrdb#592 describes if it stalls rather than erroring quickly): %v\n%s", key, value, err, out)
	}
	get := func(key, want string) {
		t.Helper()
		var out string
		var err error
		if pollUntil(60*time.Second, 300*time.Millisecond, func() bool {
			out, err = runCLI(t, cli, cliArgs("kv", "get", key)...)
			return err == nil && strings.Contains(out, want)
		}) {
			return
		}
		t.Fatalf("kv get %s never returned %q (shard may be stalled): err=%v out=%s", key, want, err, out)
	}

	// Child, then its own '/' prefix -- the exact order the report named.
	put("prefix-a/child", "child-value")
	put("prefix-a", "parent-value")
	get("prefix-a/child", "child-value")
	get("prefix-a", "parent-value")

	// The reverse order, on a second key pair so the two cases cannot mask
	// each other.
	put("prefix-b", "parent-value-2")
	put("prefix-b/child", "child-value-2")
	get("prefix-b", "parent-value-2")
	get("prefix-b/child", "child-value-2")

	// The shard must still apply and serve an entry proposed after both
	// pairs -- the property an actual breaker trip would have cost every
	// later proposal on the shard.
	put("after-the-pairs", "still-alive")
	get("after-the-pairs", "still-alive")
}

// TestRaftSMOverFileStorage_DeepKeyNeverHaltsTheShard is the end-to-end
// acceptance for review probe finding B1 against go-qrdb#592's FIRST fix
// attempt: a key built from thousands of short '/'-delimited segments
// produced an absolute path longer than PATH_MAX, so os.MkdirAll returned
// ENAMETOOLONG from inside SM.Apply — a genuine storage fault from the
// state machine's point of view, which halts the shard on every replica
// exactly as the original prefix-collision bug did. The hashed,
// content-addressed layout that replaced the per-segment one has no
// path-length dependency on the key at all, so a key this deep must apply
// cleanly, and the shard must still serve ordinary requests afterward.
func TestRaftSMOverFileStorage_DeepKeyNeverHaltsTheShard(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()

	raftPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 2)
	restPort, grpcPort := tcpPorts[0], tcpPorts[1]

	startSMFileNode(t, bin, dataDir, raftPort, restPort, grpcPort, ca)

	cliArgs := func(args ...string) []string {
		base := []string{
			"--server", fmt.Sprintf("https://127.0.0.1:%d", restPort),
			"--ca-file", ca.CertPath,
			"--timeout", "20s",
		}
		return append(base, args...)
	}

	put := func(key, value string) {
		t.Helper()
		var out string
		var err error
		if pollUntil(60*time.Second, 300*time.Millisecond, func() bool {
			out, err = runCLI(t, cli, cliArgs("kv", "put", key, value)...)
			return err == nil
		}) {
			return
		}
		t.Fatalf("kv put (key len %d) never succeeded (this is the circuit-breaker trip "+
			"a storage-layer fault would cause if the shard halted): %v\n%s", len(key), err, out)
	}
	get := func(key, want string) {
		t.Helper()
		var out string
		var err error
		if pollUntil(60*time.Second, 300*time.Millisecond, func() bool {
			out, err = runCLI(t, cli, cliArgs("kv", "get", key)...)
			return err == nil && strings.Contains(out, want)
		}) {
			return
		}
		t.Fatalf("kv get (key len %d) never returned %q (shard may be stalled): err=%v out=%s", len(key), want, err, out)
	}

	deepKey := strings.Repeat("a/", 2100) + "a"
	put(deepKey, "deep-value")
	get(deepKey, "deep-value")

	// The shard must still apply and serve an ordinary request afterward --
	// the property an actual ENAMETOOLONG-triggered halt would have cost
	// every later proposal on the shard.
	put("after-the-deep-key", "still-alive")
	get("after-the-deep-key", "still-alive")
}

// TestRaftSMOverFileStorage_ThreeNodeCluster is the clustered half of the
// phase-5 acceptance: a 3-node raft group whose replicas all apply
// through file-backed SM storage reaches quorum, accepts a write on one
// node, and serves it from the others.
func TestRaftSMOverFileStorage_ThreeNodeCluster(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)

	raftPorts := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(raftPorts)
	nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(raftPorts))

	for i := range 3 {
		args := []string{
			"start",
			"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
			"--data-dir", t.TempDir(),
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--auth-enabled=false",
			"--enable-rest",
			"--sm", "disk",
			"--sm-storage", "file",
		}
		args = append(args, nodeTLS[i]...)
		startNode(t, bin, args, fmt.Sprintf("[sm-file node%d] ", i+1))
	}
	for i := range 3 {
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	cliArgs := func(rest int, rest2 ...string) []string {
		base := []string{
			"--server", fmt.Sprintf("https://127.0.0.1:%d", rest),
			"--ca-file", ca.CertPath,
			"--timeout", "20s",
		}
		return append(base, rest2...)
	}

	// Write through node 1 (leader forwarding routes to the leader).
	var out string
	var err error
	pollUntil(90*time.Second, 500*time.Millisecond, func() bool {
		out, err = runCLI(t, cli, cliArgs(adminPorts[0], "kv", "put", "sm-file-cluster", "replicated")...)
		return err == nil
	})
	if err != nil {
		t.Fatalf("kv put through node1 never succeeded: %v\n%s", err, out)
	}

	// Read through every node.
	for i := range 3 {
		if !pollUntil(60*time.Second, 500*time.Millisecond, func() bool {
			out, err = runCLI(t, cli, cliArgs(adminPorts[i], "kv", "get", "sm-file-cluster")...)
			return err == nil && strings.Contains(out, "replicated")
		}) {
			t.Fatalf("node %d never served the replicated value: err=%v out=%s", i+1, err, out)
		}
	}
}

// TestRaftSMOverFileStorage_MaxLengthKeyNeverHaltsTheShard is the
// clustered, end-to-end acceptance for go-qrdb#592 F1: a key near
// protocol.MaxClientKeyLength (the exact boundary where a 2-byte
// key-length field's "N + keyLen" arithmetic wrapped in 16-bit arithmetic
// while keyLen was still a uint16) must apply on EVERY replica of a real
// 3-node raft group running sm_storage: file, and the shard must stay
// healthy afterward on every one of them.
//
// maxKey is MaxClientKeyLength minus margin, not the cap itself: the CLI's
// own client, with no --database/--tenant given, namespaces the key with a
// tenant/database prefix before it reaches the wire, and that prefix counts
// against the SAME 65,535-byte cap the server enforces -- a property of
// this harness's default scoping, not of the fix under test. The exact
// byte boundary (65,525-65,536) is pinned at the Apply level, on every
// state machine type, by pkg/statemachine's own boundary and raftharness
// tests; this test's job is proving the fix holds through a REAL daemon
// and the real CLI, not re-proving the exact boundary a second time.
func TestRaftSMOverFileStorage_MaxLengthKeyNeverHaltsTheShard(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)

	raftPorts := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(raftPorts)
	nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(raftPorts))

	for i := range 3 {
		args := []string{
			"start",
			"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
			"--data-dir", t.TempDir(),
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
			"--auth-enabled=false",
			"--enable-rest",
			"--sm", "disk",
			"--sm-storage", "file",
		}
		args = append(args, nodeTLS[i]...)
		startNode(t, bin, args, fmt.Sprintf("[sm-file-maxkey node%d] ", i+1))
	}
	for i := range 3 {
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	cliArgs := func(rest int, rest2 ...string) []string {
		base := []string{
			"--server", fmt.Sprintf("https://127.0.0.1:%d", rest),
			"--ca-file", ca.CertPath,
			"--timeout", "20s",
		}
		return append(base, rest2...)
	}

	maxKey := strings.Repeat("k", 65400)

	// Write the max-length key through node 1 (leader forwarding routes to
	// the leader).
	var out string
	var err error
	pollUntil(90*time.Second, 500*time.Millisecond, func() bool {
		out, err = runCLI(t, cli, cliArgs(adminPorts[0], "kv", "put", maxKey, "max-length-value")...)
		return err == nil
	})
	if err != nil {
		t.Fatalf("kv put of a 65535-byte key never succeeded: %v\n%s", err, out)
	}

	// Read the max-length key, and confirm the shard is healthy, through
	// EVERY node.
	for i := range 3 {
		if !pollUntil(60*time.Second, 500*time.Millisecond, func() bool {
			out, err = runCLI(t, cli, cliArgs(adminPorts[i], "kv", "get", maxKey)...)
			return err == nil && strings.Contains(out, "max-length-value")
		}) {
			t.Fatalf("node %d never served the 65535-byte key's value: err=%v out=%s", i+1, err, out)
		}

		out, err = runCLI(t, cli, cliArgs(adminPorts[i], "kv", "put",
			fmt.Sprintf("after-maxkey-node%d", i+1), "still-alive")...)
		if err != nil {
			t.Fatalf("node %d unhealthy after the max-length key: %v\n%s", i+1, err, out)
		}
	}
}
