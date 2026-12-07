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

// run_modes_standalone_cli_test.go is the per-mode integration suite for
// the ratified run-modes split (docs/run-modes.md): a qrdbd booted with
// --mode standalone serves standard database operations plus the security
// core over EVERY transport, serves the coordination families as raft mode
// does (go-qrdb#582), and reports a truthful capability profile.
package integration_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// writeStandaloneModeConfig writes a daemon YAML enabling the passphrase
<<<<<<< HEAD
// seal barrier (the security core must run in standalone too) and
// storage.backend set to the given local storage backend, which is what the
// standalone composition branch selects its engine from (a databases entry's
// backend records that database only), followed by extraYAML (a leading
// "storage:" section in extraYAML joins the storage block).
func writeStandaloneModeConfig(t *testing.T, backend, extraYAML string) string {
	t.Helper()
	return writeStandaloneModeConfigSealed(t, backend, extraYAML, "passphrase")
}

// writeStandaloneModeConfigSealed is writeStandaloneModeConfig with the
// seal strategy named: "passphrase" (an encrypting system barrier) or
// "none" (a barrier present but encrypting nothing).
func writeStandaloneModeConfigSealed(t *testing.T, backend, extraYAML, strategy string) string {
	t.Helper()
	// An extraYAML that opens with its own storage section (storage tuning)
	// continues this one: YAML refuses a repeated top-level key.
	yaml := fmt.Sprintf("seal:\n  enabled: true\n  strategy: %s\nstorage:\n  backend: %q\n", strategy, backend) +
		strings.TrimPrefix(extraYAML, "storage:\n")
=======
// seal barrier (the security core must run in standalone too) and a single
// default database on the given local storage backend, followed by
// extraYAML. storage.backend names the same backend: it is what the
// standalone composition branch selects its node store from (databases[]
// never does, row 923).
// withStorageBackend returns yaml with storage.backend set to backend: the
// key goes into the document's top-level storage: section when it has one
// (a test's extra YAML may carry storage tuning or volume pools), else a
// storage: section is appended.
func withStorageBackend(backend, yaml string) string {
	line := fmt.Sprintf("  backend: %q\n", backend)
	switch {
	case strings.HasPrefix(yaml, "storage:\n"):
		return "storage:\n" + line + strings.TrimPrefix(yaml, "storage:\n")
	case strings.Contains(yaml, "\nstorage:\n"):
		return strings.Replace(yaml, "\nstorage:\n", "\nstorage:\n"+line, 1)
	default:
		if yaml != "" && !strings.HasSuffix(yaml, "\n") {
			yaml += "\n"
		}
		return yaml + "storage:\n" + line
	}
}

func writeStandaloneModeConfig(t *testing.T, backend, extraYAML string) string {
	t.Helper()
	yaml := withStorageBackend(backend, fmt.Sprintf("seal:\n  enabled: true\n  strategy: passphrase\ndatabases:\n  - name: \"default\"\n    backend: %q\n", backend)+extraYAML)
>>>>>>> origin/main
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "qrdbd.yaml")
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatalf("writeStandaloneModeConfig: %v", err)
	}
	return cfgPath
}

// startStandaloneModeNode boots a raft-free (--mode standalone) qrdbd with
// every transport enabled, auth on, TLS configured, and the passphrase
// system barrier initialized and unsealed — the standalone counterpart of
// startMultiProtocolNode. No raft identity flags are passed: standalone
// requires none.
func startStandaloneModeNode(t *testing.T, backend string) *multiProtoNode {
	t.Helper()
	return startStandaloneModeNodeWithConfig(t, backend, "")
}

// startStandaloneModeNodeWithConfig is startStandaloneModeNode with
// extraYAML appended to the node's configuration file, for a test whose
// subject is a top-level configuration section.
func startStandaloneModeNodeWithConfig(t *testing.T, backend, extraYAML string) *multiProtoNode {
	t.Helper()
	return startStandaloneModeNodeSealed(t, backend, extraYAML, "passphrase")
}

// startStandaloneModeNodeUnencrypted is startStandaloneModeNodeWithConfig
// with the "none" seal strategy: the system barrier is present but
// encrypts nothing, so a binding a barrier would refuse (objstore) can
// provision.
func startStandaloneModeNodeUnencrypted(t *testing.T, backend, extraYAML string) *multiProtoNode {
	t.Helper()
	return startStandaloneModeNodeSealed(t, backend, extraYAML, "none")
}

func startStandaloneModeNodeSealed(t *testing.T, backend, extraYAML, strategy string) *multiProtoNode {
	t.Helper()

	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()
	cfgPath := writeStandaloneModeConfigSealed(t, backend, extraYAML, strategy)

	sockDir, err := os.MkdirTemp("", "qrdb-sa-")
	if err != nil {
		t.Fatalf("startStandaloneModeNode: socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	unixSocket := filepath.Join(sockDir, "qrdbd.sock")

	quicPorts := allocatePorts(t, 1)
	tcpPorts := allocateTCPPorts(t, 3) // admin (REST), grpc, mcp

	restPort := tcpPorts[0]
	grpcPort := tcpPorts[1]
	mcpPort := tcpPorts[2]
	quicPort := quicPorts[0]

	passphrase := "standalone-mode-harness-passphrase"
	if strategy == "none" {
		passphrase = ""
	}

	args := []string{
		"start",
		"--config", cfgPath,
		"--mode", "standalone",
		"--data-dir", dataDir,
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

	proc := startNode(t, bin, args, fmt.Sprintf("[standalone backend=%s] ", backend))

	// The pre-host sealed-window listener is mode-independent: the barrier
	// must be initialized and unsealed before the data plane (LocalBackend
	// here, not a raft host) comes up.
	waitForBarrierStatusReachable(t, ca, restPort, 90*time.Second)
	initAndUnsealBarrier(t, ca, restPort, passphrase)

	waitForAdmin(t, ca.Pool, restPort, 90*time.Second)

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
	return n
}

// TestStandaloneMode_StandardOpsAndRefusals_PerProtocol boots ONE
// standalone daemon (pebble backend — the production default) and, over
// each of the five transports, verifies:
//
//  1. standard operations serve (kv put/get/exists/delete, database
//     create/list),
//  2. the capability profile is truthful (mode standalone; mvcc, watch,
//     lease, lock, cluster, backup, rebalance all false; kv, batch, index
//     and TRANSACTION true — see the go-qrdb#62 amendment in
//     docs/run-modes.md),
//  3. the coordination families (MVCC revision, lease grant) are served.
func TestStandaloneMode_StandardOpsAndRefusals_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startStandaloneModeNode(t, "pebble")

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			key := "sa-" + proto.name

			// --- 1. Standard operations serve. -------------------------
			if out, err := runCLIProto(t, node, proto, "kv", "put", key, "v1"); err != nil {
				t.Fatalf("kv put: %v\n%s", err, out)
			}
			out, err := runCLIProto(t, node, proto, "kv", "get", key)
			if err != nil {
				t.Fatalf("kv get: %v\n%s", err, out)
			}
			if !strings.Contains(out, "v1") {
				t.Fatalf("kv get output %q does not contain the stored value", out)
			}
			if out, err := runCLIProto(t, node, proto, "kv", "exists", key); err != nil {
				t.Fatalf("kv exists: %v\n%s", err, out)
			}
			if out, err := runCLIProto(t, node, proto, "kv", "delete", key); err != nil {
				t.Fatalf("kv delete: %v\n%s", err, out)
			}
			if out, err := runCLIProto(t, node, proto, "database", "list"); err != nil {
				t.Fatalf("database list: %v\n%s", err, out)
			}

			// --- 2. Capabilities are truthful. --------------------------
			out, err = runCLIProto(t, node, proto, "--output", "json", "admin", "capabilities")
			if err != nil {
				t.Fatalf("admin capabilities: %v\n%s", err, out)
			}
			var caps struct {
				Mode        string `json:"mode"`
				KV          bool   `json:"kv"`
				Batch       bool   `json:"batch"`
				Index       bool   `json:"index"`
				MVCC        bool   `json:"mvcc"`
				Watch       bool   `json:"watch"`
				Lease       bool   `json:"lease"`
				Lock        bool   `json:"lock"`
				Transaction bool   `json:"transaction"`
				Cluster     bool   `json:"cluster"`
				Backup      bool   `json:"backup"`
				Rebalance   bool   `json:"rebalance"`
			}
			jsonStart := strings.Index(out, "{")
			if jsonStart < 0 {
				t.Fatalf("admin capabilities output carries no JSON: %s", out)
			}
			if err := json.Unmarshal([]byte(out[jsonStart:]), &caps); err != nil {
				t.Fatalf("decode capabilities %q: %v", out, err)
			}
			if caps.Mode != "standalone" {
				t.Errorf("capabilities mode = %q, want standalone", caps.Mode)
			}
			if !caps.KV || !caps.Batch || !caps.Index {
				t.Error("core kv/batch/index must be true in standalone")
			}
			for name, v := range map[string]bool{
				"cluster": caps.Cluster,
				"backup":  caps.Backup, "rebalance": caps.Rebalance,
			} {
				if v {
					t.Errorf("capabilities %s = true, want false (raft-only)", name)
				}
			}
			for name, v := range map[string]bool{
				"mvcc": caps.MVCC, "watch": caps.Watch, "lease": caps.Lease, "lock": caps.Lock,
			} {
				if !v {
					t.Errorf("capabilities %s = false, want true (served in both modes, go-qrdb#582)", name)
				}
			}
			// Transactions are served in every mode (owner ruling
			// 2026-08-23, go-qrdb#62): consensus is what makes a
			// compare-and-swap linearizable across REPLICAS, and a
			// standalone node has none. Asserted per protocol because the
			// capability travels a different encoder on each.
			if !caps.Transaction {
				t.Error("capabilities transaction = false; standalone serves " +
					"compare-and-swap, so the report must say so")
			}

			// --- 2b. Transactions actually EXECUTE. ---------------------
			// The capability assertion above says standalone serves CAS;
			// this proves it over the same transport, because a truthful
			// capability report and a working primitive are different
			// claims. The guarded create is run TWICE: the second must
			// report Succeeded=false rather than overwrite, since "did I
			// win the claim?" is the only thing a key store asks a CAS.
			txKey := "sa-tx-" + proto.name
			if resp := runTxPutIfAbsent(t, node, proto, txKey, "first"); !resp.Succeeded {
				t.Fatalf("guarded create of an absent key must succeed over %s", proto.name)
			}
			if resp := runTxPutIfAbsent(t, node, proto, txKey, "second"); resp.Succeeded {
				t.Errorf("guarded create of a PRESENT key succeeded over %s", proto.name)
			}
			out, err = runCLIProto(t, node, proto, "kv", "get", txKey)
			if err != nil {
				t.Fatalf("kv get after tx: %v\n%s", err, out)
			}
			if !strings.Contains(out, "first") {
				t.Errorf("the losing writer overwrote the winner over %s: %q", proto.name, out)
			}

			// --- 3. The coordination families are served. ---------------
			// kv revision -> MVCC CurrentRevision; lease grant -> lease.
			// Both used to be refused with "requires mode: raft"; a
			// standalone node serves them like a raft node (go-qrdb#582).
			for _, pos := range [][]string{
				{"kv", "revision"},
				{"lease", "grant", "--ttl", "5"},
			} {
				if out, err := runCLIProto(t, node, proto, pos...); err != nil {
					t.Errorf("%v must be served in standalone over %s: %v\n%s", pos, proto.name, err, out)
				}
			}
		})
	}
}

// TestStandaloneMode_BootsPerBackend verifies the standalone daemon boots
// and serves a KV round-trip over REST on each remaining supported local
// backend (memory and file; pebble is covered by the per-protocol suite
// above).
func TestStandaloneMode_BootsPerBackend(t *testing.T) {
	for _, backend := range []string{"memory", "file"} {
		backend := backend
		t.Run(backend, func(t *testing.T) {
			node := startStandaloneModeNode(t, backend)
			rest := multiProtocols[0] // rest

			if out, err := runCLIProto(t, node, rest, "kv", "put", "sa-be", "v1"); err != nil {
				t.Fatalf("kv put: %v\n%s", err, out)
			}
			out, err := runCLIProto(t, node, rest, "kv", "get", "sa-be")
			if err != nil {
				t.Fatalf("kv get: %v\n%s", err, out)
			}
			if !strings.Contains(out, "v1") {
				t.Fatalf("kv get output %q does not contain the stored value", out)
			}
		})
	}
}

// TestStandaloneMode_NodeStoreFromStorageBackend_PerProtocol proves the
// standalone node's local store follows storage.backend, never a databases
// entry (#923 slice 2): storage.backend file with a databases entry "other"
// on memory boots a file engine (its directory under the data dir, no pebble
// store), serves KV on every transport, and records "other" with its own
// backend, memory, on every transport.
func TestStandaloneMode_NodeStoreFromStorageBackend_PerProtocol(t *testing.T) {
	node := startStandaloneModeNodeWithConfig(t, "file",
		"databases:\n  - name: \"other\"\n    backend: memory\n")

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			key := "sa-store-" + proto.name
			if out, err := runCLIProto(t, node, proto, "kv", "put", key, "v-"+proto.name); err != nil {
				t.Fatalf("[%s] kv put: %v\n%s", proto.name, err, out)
			}
			out, err := runCLIProto(t, node, proto, "kv", "get", key)
			if err != nil {
				t.Fatalf("[%s] kv get: %v\n%s", proto.name, err, out)
			}
			if !strings.Contains(out, "v-"+proto.name) {
				t.Fatalf("[%s] kv get output %q does not contain the stored value", proto.name, out)
			}

			info := cliDatabaseInfo(t, node, proto, "other")
			if info.Backend != "memory" {
				t.Fatalf("[%s] database info other: Backend = %q, want memory (the entry's own record)", proto.name, info.Backend)
			}
		})
	}

	// The file engine (lifecycle.NewLocalStorage's file case) keeps its
	// store under <data-dir>/file; the pebble case would open
	// <data-dir>/pebble. Neither a memory store nor pebble was chosen.
	entries, err := os.ReadDir(filepath.Join(node.dataDir, "file"))
	if err != nil {
		t.Fatalf("file engine store: %v (storage.backend file did not pick the node store)", err)
	}
	if len(entries) == 0 {
		t.Fatalf("file engine store %s is empty after KV writes", filepath.Join(node.dataDir, "file"))
	}
	if _, err := os.Stat(filepath.Join(node.dataDir, "pebble")); !os.IsNotExist(err) {
		t.Fatalf("pebble store present under the data dir (stat err %v), want the file engine only", err)
	}
}

// runTxPutIfAbsent drives `qrdb tx execute` with a guarded-create
// transaction over the given protocol. The request is built from the SDK's
// own transport types rather than hand-written JSON so the enum values and
// the base64 key/value encoding come from the same source the daemon
// decodes with -- a hand-written fixture that disagreed would fail as a
// transaction bug.
func runTxPutIfAbsent(t *testing.T, node *multiProtoNode, proto multiProtocol, key, value string) txResult {
	t.Helper()

	req := transport.TransactionRequest{
		Compares: []transport.Compare{{
			Key:            []byte(key),
			Target:         transport.CompareCreateRevision,
			Result:         transport.CompareEqual,
			CreateRevision: 0,
		}},
		SuccessOps: []transport.Op{{
			Type:  transport.OpPut,
			Key:   []byte(key),
			Value: []byte(value),
		}},
	}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal transaction: %v", err)
	}
	path := filepath.Join(t.TempDir(), "tx.json")
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatalf("write transaction file: %v", err)
	}

	out, err := runCLIProto(t, node, proto, "--output", "json", "tx", "execute", "--file", path)
	if err != nil {
		t.Fatalf("tx execute over %s: %v\n%s", proto.name, err, out)
	}
	jsonStart := strings.Index(out, "{")
	if jsonStart < 0 {
		t.Fatalf("tx execute output carries no JSON: %s", out)
	}
	var res txResult
	if err := json.Unmarshal([]byte(out[jsonStart:]), &res); err != nil {
		t.Fatalf("decode tx result %q: %v", out, err)
	}
	return res
}
