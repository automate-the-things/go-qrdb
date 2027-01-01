// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestClusterCA_SelfIssued_SurvivesKeyDeletionAndRestart_CLI_PerProtocol is
// the end-to-end proof for go-qrdb hotfix/cakey-restart's first cause: a single-node
// daemon with NO --tls-* flags self-generates the cluster CA (Key A) and
// its own leaf, confirms Key A durably persisted into the replicated
// store, and -- per docs/certificate-authority/architecture.md, "Bootstrap
// crash window" -- deletes its own local ca-key.pem cache once that is
// confirmed (cmd/qrdbd's confirmClusterCAPersisted). A restart over the
// SAME data directory then offers the cached ca.pem with NO key, and must
// LOAD the persisted material rather than refuse: before
// cakey.SoftwareProvider.AdoptIfAbsent's fix (c3225812c), it PEM-decoded
// the empty key and refused with "adopted key is not valid EC PRIVATE KEY
// PEM", so no v0.40.0-alpha node could restart.
//
// It runs over every CLI-selectable transport. The bootstrap/key-deletion/kill/
// restart cycle happens once -- it is a daemon-internal event, not a CLI
// operation -- but every transport's TLS listener serves the SAME
// self-generated, Key-A-signed leaf certificate, so a `kv put`/`kv get`
// round trip over each of REST, gRPC, QUIC, MCP, and Unix, both before Key
// A is evicted from disk and after the restart reloads it, proves
// cakey.SoftwareProvider.AdoptIfAbsent's fix holds for every transport's
// connection stack, not just REST's.
func TestClusterCA_SelfIssued_SurvivesKeyDeletionAndRestart_CLI_PerProtocol(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)

	dataDir := t.TempDir()
	cfgPath := writeSealYAML(t, "seal:\n  enabled: true\n  strategy: none\n")
	raftPort := allocatePorts(t, 1)[0]
	quicPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 3)
	adminPort, grpcPort, mcpPort := tcpPorts[0], tcpPorts[1], tcpPorts[2]

	// Unix socket paths are limited to ~108 bytes by the kernel; keep the
	// socket under a short /tmp path exactly as multi_protocol_helpers_test.go
	// does for the same reason.
	sockDir, err := os.MkdirTemp("", "qrdb-clusterca-")
	if err != nil {
		t.Fatalf("socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	unixSocket := filepath.Join(sockDir, "qrdbd.sock")

	args := []string{
		"start",
		"--config", cfgPath,
		"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", raftPort),
		"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", raftPort),
		"--raft-data-dir", dataDir,
		"--raft-sm-type", "pebble",
		"--discovery-method", "static",
		"--raft-peers", fmt.Sprintf("1=127.0.0.1:%d", raftPort),
		"--raft-shard-id", "1",
		"--raft-replica-id", "1",
		"--server-admin-port", fmt.Sprintf("%d", adminPort),
		"--server-grpc-port", fmt.Sprintf("%d", grpcPort),
		"--auth-enabled=false",
		"--protocols-rest",
		"--protocols-grpc",
		"--protocols-quic", "--server-quic-port", fmt.Sprintf("%d", quicPort),
		"--protocols-mcp", "--mcp-port", fmt.Sprintf("%d", mcpPort),
		"--protocols-unix", "--unix-socket-path", unixSocket,
		// Deliberately no --tls-ca-file/--tls-cert-file/--tls-key-file: the
		// daemon must self-generate Key A (and its own TLS leaf) under
		// dataDir, exercising confirmClusterCAPersisted's adopt-then-delete
		// path rather than the BYO-TLS one (TLSBundle.ExplicitTLS).
	}

	caPath := filepath.Join(dataDir, "ca.pem")
	keyPath := filepath.Join(dataDir, "ca-key.pem")

	cmd := startNode(t, bin, args, "[clusterca-perprotocol-r1] ")
	waitForFile(t, caPath, 30*time.Second)

	connArgs := []string{
		"--server", fmt.Sprintf("https://127.0.0.1:%d", adminPort),
		"--ca-file", caPath,
		"--timeout", "20s",
	}
	pollUntilSealedListenerUp(t, cli, connArgs, 30*time.Second)
	credDir := t.TempDir()
	bootAdminIdentity(t, cli, caPath, adminPort, "SOPIN12345", "USERPIN12345",
		filepath.Join(credDir, "admin-cert.pem"), filepath.Join(credDir, "admin-key.pem"), "",
		"--barrier-strategy", "none")
	waitForHealthy(t, dataDir, 60*time.Second)
	pollUntilCLISucceeds(t, cli, connArgs, 60*time.Second)

	protoConnArgs := func(proto multiProtocol) []string {
		var serverURL string
		switch proto.name {
		case "rest":
			serverURL = fmt.Sprintf("%s://127.0.0.1:%d", proto.scheme, adminPort)
		case "grpc":
			serverURL = fmt.Sprintf("%s://127.0.0.1:%d", proto.scheme, grpcPort)
		case "quic":
			serverURL = fmt.Sprintf("%s://127.0.0.1:%d", proto.scheme, quicPort)
		case "mcp":
			serverURL = fmt.Sprintf("%s://127.0.0.1:%d", proto.scheme, mcpPort)
		case "unix":
			serverURL = "unix://" + unixSocket
		}
		return []string{"--server", serverURL, "--ca-file", caPath, "--timeout", "20s"}
	}

	// Every transport's TLS listener serves the same self-generated,
	// Key-A-signed leaf: prove each one is reachable before Key A is
	// deleted from disk.
	for _, proto := range multiProtocols {
		key := "clusterca-survivor-" + proto.name
		if out, err := runQRDB(t, cli, protoConnArgs(proto), "kv", "put", key, "v1"); err != nil {
			t.Fatalf("[%s] kv put (pre-restart): %v\noutput: %s", proto.name, err, out)
		}
	}

	// confirmClusterCAPersisted deletes ca-key.pem only after it has
	// confirmed the key durably persisted into the replicated store --
	// poll rather than assert immediately, since that runs after Raft
	// leader election settles, not at the moment waitForHealthy returns.
	if !pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
		_, err := os.Stat(keyPath)
		return os.IsNotExist(err)
	}) {
		t.Fatal("ca-key.pem was never removed after confirmed persistence")
	}

	// Kill hard, same as the sm-storage-file durability test: the fix must
	// not depend on a graceful shutdown path.
	killNode(t, cmd)

	// Restart over the SAME data directory and ports.
	startNode(t, bin, args, "[clusterca-perprotocol-r2] ")
	// A none node unseals itself at restart: no unseal call
	// (docs/barrier-seal/cli.md, `qrdb barrier unseal`).
	waitForHealthy(t, dataDir, 60*time.Second)
	pollUntilCLISucceeds(t, cli, connArgs, 60*time.Second)
	if barrierStatus(t, cli, connArgs).Sealed {
		t.Fatal("expected the none barrier to unseal itself at restart")
	}

	// Every transport's TLS stack must also work against the RELOADED Key
	// A after the restart.
	for _, proto := range multiProtocols {
		key := "clusterca-survivor-" + proto.name
		var out string
		var err error
		pollUntil(30*time.Second, 300*time.Millisecond, func() bool {
			out, err = runQRDB(t, cli, protoConnArgs(proto), "kv", "get", key)
			return err == nil && strings.Contains(out, "v1")
		})
		if err != nil || !strings.Contains(out, "v1") {
			t.Fatalf("[%s] value did not survive the restart: err=%v out=%s", proto.name, err, out)
		}
	}
}
