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
	"bytes"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Table-Driven: SM Type x Discovery x Node Count
// ---------------------------------------------------------------------------

type cliTestCase struct {
	name      string
	smType    string
	discovery string
	nodes     int
}

// startTestCases is the healthy-startup matrix. Every --raft-sm-type type serves the
// guarded batches first boot's atomic role/user creation commits (go-qrdb#136,
// option A), so "memory" and "concurrent" -- the two types go-qrdb#555 once
// refused at first boot -- sit beside the default "pebble" and "mvcc" here.
// TestCLI_Start_EverySMTypeCompletesFirstBoot below proves they get all the
// way through first boot, which host.id alone does not.
var startTestCases = []cliTestCase{
	{name: "pebble/static/1-node", smType: "pebble", discovery: "static", nodes: 1},
	{name: "mvcc/static/1-node", smType: "mvcc", discovery: "static", nodes: 1},
	{name: "mvcc/static/3-node", smType: "mvcc", discovery: "static", nodes: 3},
	{name: "memory/static/1-node", smType: "memory", discovery: "static", nodes: 1},
	{name: "memory/static/3-node", smType: "memory", discovery: "static", nodes: 3},
	{name: "concurrent/static/1-node", smType: "concurrent", discovery: "static", nodes: 1},
	{name: "concurrent/static/3-node", smType: "concurrent", discovery: "static", nodes: 3},
}

func TestCLI_Start_TableDriven(t *testing.T) {
	binary := buildBinary(t)

	for _, tc := range startTestCases {
		t.Run(tc.name, func(t *testing.T) {
			ca := generateTestCA(t)
			ports := allocatePorts(t, tc.nodes)
			adminPorts := allocateTCPPorts(t, tc.nodes)
			grpcPorts := allocateTCPPorts(t, tc.nodes)
			peersFlag := buildPeersFlag(ports)
			nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(ports))
			dataDirs := make([]string, tc.nodes)

			for i := range tc.nodes {
				dataDir := t.TempDir()
				dataDirs[i] = dataDir

				args := []string{
					"start",
					"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[i]),
					"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
					"--raft-data-dir", dataDir,
					"--raft-sm-type", tc.smType,
					"--discovery-method", tc.discovery,
					"--raft-peers", peersFlag,
					"--raft-member-identities", memberIDs,
					"--raft-shard-id", "1",
					"--raft-replica-id", fmt.Sprintf("%d", i+1),
					"--server-admin-port", fmt.Sprintf("%d", adminPorts[i]),
					"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
				}
				args = append(args, nodeTLS[i]...)

				prefix := fmt.Sprintf("[node%d] ", i+1)
				startNode(t, binary, args, prefix)
			}

			bootstrapNodes(t, ca, adminPorts...)

			// Wait for all nodes to become healthy.
			for i, dir := range dataDirs {
				waitForHealthy(t, dir, 30*time.Second)
				t.Logf("node %d healthy", i+1)
			}
			t.Log("cluster formed successfully")
		})
	}
}

// ---------------------------------------------------------------------------
// Graceful Shutdown
// ---------------------------------------------------------------------------

func TestCLI_Start_GracefulShutdown(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	dataDir := t.TempDir()

	args := []string{
		"start",
		"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[0]),
		"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
		"--raft-data-dir", dataDir,
		"--raft-sm-type", "pebble",
		"--discovery-method", "static",
		"--raft-peers", fmt.Sprintf("1=127.0.0.1:%d", ports[0]),
		"--raft-shard-id", "1",
		"--raft-replica-id", "1",
		"--server-admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, ca.tlsFlags(t)...)

	cmd := spawnNode(t, binary, args, &logWriter{t: t, prefix: "[node1] "})

	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
	waitForAdmin(t, ca.Pool, adminPorts[0], 30*time.Second)

	// Send SIGTERM for graceful shutdown.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("Signal failed: %v", err)
	}

	if err := awaitNodeExit(t, cmd, 10*time.Second); err != nil {
		t.Fatalf("process exited with error: %v", err)
	}
	t.Log("node shut down gracefully with exit code 0")
}

// ---------------------------------------------------------------------------
// Cluster Formation (host.id files)
// ---------------------------------------------------------------------------

func TestCLI_Start_ClusterFormation(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(ports)
	nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(ports))
	dataDirs := make([]string, 3)

	for i := range 3 {
		dataDir := t.TempDir()
		dataDirs[i] = dataDir

		args := []string{
			"start",
			"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--raft-data-dir", dataDir,
			"--raft-sm-type", "pebble",
			"--discovery-method", "static",
			"--raft-peers", peersFlag,
			"--raft-member-identities", memberIDs,
			"--raft-shard-id", "1",
			"--raft-replica-id", fmt.Sprintf("%d", i+1),
			"--server-admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
		}
		args = append(args, nodeTLS[i]...)

		prefix := fmt.Sprintf("[node%d] ", i+1)
		startNode(t, binary, args, prefix)
	}

	bootstrapNodes(t, ca, adminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 30*time.Second)

		// Verify host.id file exists.
		hostIDPath := fmt.Sprintf("%s/nodehost/host.id", dir)
		info, err := os.Stat(hostIDPath)
		if err != nil {
			t.Fatalf("node %d: host.id not found: %v", i+1, err)
		}
		if info.Size() == 0 {
			t.Errorf("node %d: host.id is empty", i+1)
		}
		t.Logf("node %d: host.id created (%d bytes)", i+1, info.Size())
	}
}

// ---------------------------------------------------------------------------
// Error Path Tests
// ---------------------------------------------------------------------------

func TestCLI_Start_InvalidSM(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "start",
		"--raft-sm-type", "bogus",
		"--raft-peers", "1=127.0.0.1:9001",
		"--raft-data-dir", t.TempDir(),
	)
	if err == nil {
		t.Fatal("expected non-zero exit for invalid SM type")
	}
	if !strings.Contains(out, "raft.sm_type") {
		t.Errorf("expected an error that names raft.sm_type, got: %s", out)
	}
}

// TestCLI_Start_EverySMTypeCompletesFirstBoot is the end-to-end pin for
// go-qrdb#136 option A. It replaces a test that asserted the opposite: under
// go-qrdb#555 alone "memory" and "concurrent" had no transaction plane, the
// boot-time guarded-batch probe refused them, and the daemon exited. Since
// option A every sm_type decides guarded batches against its own keyspace
// (docs/firstboot/cli.md: "No registered type does" fail the probe), so the
// same daemon must pass the probe, create the system roles and the admin user
// atomically, open its admin API -- which starts only after first boot
// completes -- and serve a write. A daemon that still refused would exit, and
// its admin API would never answer.
func TestCLI_Start_EverySMTypeCompletesFirstBoot(t *testing.T) {
	binary := buildBinary(t)

	for _, smType := range []string{"memory", "concurrent"} {
		t.Run(smType, func(t *testing.T) {
			// One CA per subtest: the CA caches its bootstrap admin identity
			// in the first caller's TempDir, which ends with that subtest.
			ca := generateTestCA(t)
			ports := allocatePorts(t, 1)
			adminPorts := allocateTCPPorts(t, 1)
			grpcPorts := allocateTCPPorts(t, 1)
			dataDir := t.TempDir()

			args := []string{
				"start",
				"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[0]),
				"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
				"--raft-data-dir", dataDir,
				"--raft-sm-type", smType,
				"--discovery-method", "static",
				"--raft-peers", fmt.Sprintf("1=127.0.0.1:%d", ports[0]),
				"--raft-shard-id", "1",
				"--raft-replica-id", "1",
				"--server-admin-port", fmt.Sprintf("%d", adminPorts[0]),
				"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
			}
			args = append(args, ca.tlsFlags(t)...)

			startNode(t, binary, args, fmt.Sprintf("[sm=%s] ", smType))
			bootstrapNodes(t, ca, adminPorts[0])
			waitForAdmin(t, ca.Pool, adminPorts[0], 60*time.Second)

			key := "firstboot-" + smType
			want := []byte("served-by-" + smType)
			httpPut(t, ca, adminPorts[0], key, want)
			if got := httpGet(t, ca, adminPorts[0], key); !bytes.Equal(got, want) {
				t.Fatalf("GET %s = %q, want %q", key, got, want)
			}
		})
	}
}

func TestCLI_Start_InvalidDiscovery(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "start",
		"--discovery-method", "bogus",
		"--raft-peers", "1=127.0.0.1:9001",
		"--raft-data-dir", t.TempDir(),
	)
	if err == nil {
		t.Fatal("expected non-zero exit for invalid discovery method")
	}
	if !strings.Contains(out, "discovery.method") {
		t.Errorf("expected an error that names discovery.method, got: %s", out)
	}
}

func TestCLI_Start_NoPeers(t *testing.T) {
	// Static discovery without --raft-peers is the documented single-node
	// default (`--discovery-method` help: "static (default, single-node)"), not a
	// refusal: the node bootstraps a one-member cluster and serves.
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	nodeTLS, _ := ca.clusterNodeTLS(t, 1)
	dataDir := t.TempDir()

	args := []string{
		"start",
		"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[0]),
		"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
		"--raft-data-dir", dataDir,
		"--discovery-method", "static",
		"--server-admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, nodeTLS[0]...)
	startNode(t, binary, args, "[nopeers] ")

	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
}

func TestCLI_Start_InvalidPeerFormat(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "start",
		"--discovery-method", "static",
		"--raft-peers", "badformat",
		"--raft-data-dir", t.TempDir(),
	)
	if err == nil {
		t.Fatal("expected non-zero exit for invalid peer format")
	}
	if !strings.Contains(out, "badformat") {
		t.Errorf("expected error mentioning 'badformat', got: %s", out)
	}
}

func TestCLI_Start_MissingMulticastSecret(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "start",
		"--discovery-method", "multicast",
		"--discovery-multicast-secret", "",
		"--raft-data-dir", t.TempDir(),
	)
	if err == nil {
		t.Fatal("expected non-zero exit when multicast-secret is missing")
	}
	if !strings.Contains(strings.ToLower(out), "multicast-secret") {
		t.Errorf("expected error mentioning 'multicast-secret', got: %s", out)
	}
}

func TestCLI_Start_MissingDNSDomain(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "start",
		"--discovery-method", "dns",
		"--raft-data-dir", t.TempDir(),
	)
	if err == nil {
		t.Fatal("expected non-zero exit when dns-domain is missing")
	}
	if !strings.Contains(strings.ToLower(out), "dns-domain") {
		t.Errorf("expected error mentioning 'dns-domain', got: %s", out)
	}
}

func TestCLI_Start_AllFlags(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	dataDir := t.TempDir()

	// Test that all flags are accepted without error. --raft-shard-id is pinned
	// to 1 (shard.ShardKV): the flag is deprecated and system services
	// (database provisioning, the leader wait admin/health depend on)
	// always target the system shard regardless of its value, so any other
	// value starts a Raft shard that never satisfies them and the node
	// never finishes provisioning.
	args := []string{
		"start",
		"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[0]),
		"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
		"--raft-data-dir", dataDir,
		"--raft-deployment-id", "42",
		"--raft-sm-type", "pebble",
		"--discovery-method", "static",
		"--raft-peers", fmt.Sprintf("1=127.0.0.1:%d", ports[0]),
		"--raft-shard-id", "1",
		"--raft-replica-id", "1",
		"--server-admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, ca.tlsFlags(t)...)

	cmd := startNode(t, binary, args, "[allflags] ")
	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
	waitForAdmin(t, ca.Pool, adminPorts[0], 30*time.Second)

	// Verify the node actually serves its shard, not just that the process
	// came up: the status command reports the shard a node serves, and a
	// typo or dropped flag here would still pass waitForHealthy.
	adminCert, adminKey := ca.boundAdminCert(t, dataDir)
	out, err := runCLI(t, binary, "status",
		"--address", fmt.Sprintf("127.0.0.1:%d", adminPorts[0]),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", adminCert,
		"--tls-key-file", adminKey)
	if err != nil {
		t.Fatalf("status command failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "Shard 1:") {
		t.Errorf("status output should contain 'Shard 1:', got: %s", out)
	}

	cmd.Process.Signal(syscall.SIGTERM)
}

// ---------------------------------------------------------------------------
// Subcommand Tests
// ---------------------------------------------------------------------------

func TestCLI_Version(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "version")
	if err != nil {
		t.Fatalf("version command failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "QuicRaft DB v") {
		t.Errorf("expected version output containing 'QuicRaft DB v', got: %s", out)
	}
	if !strings.Contains(out, "commit:") {
		t.Errorf("expected version output containing 'commit:', got: %s", out)
	}
	if !strings.Contains(out, "built:") {
		t.Errorf("expected version output containing 'built:', got: %s", out)
	}
}

func TestCLI_Status(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	dataDir := t.TempDir()

	args := []string{
		"start",
		"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[0]),
		"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
		"--raft-data-dir", dataDir,
		"--raft-sm-type", "pebble",
		"--discovery-method", "static",
		"--raft-peers", fmt.Sprintf("1=127.0.0.1:%d", ports[0]),
		"--raft-shard-id", "1",
		"--raft-replica-id", "1",
		"--server-admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, ca.tlsFlags(t)...)

	startNode(t, binary, args, "[node1] ")
	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
	waitForAdmin(t, ca.Pool, adminPorts[0], 30*time.Second)

	// Generate admin client cert from the test CA (external TLS mode
	// means the binary doesn't have the CA key to generate one).
	adminCert, adminKey := ca.boundAdminCert(t, dataDir)

	out, err := runCLI(t, binary, "status",
		"--address", fmt.Sprintf("127.0.0.1:%d", adminPorts[0]),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", adminCert,
		"--tls-key-file", adminKey)
	if err != nil {
		t.Fatalf("status command failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "Node ID:") {
		t.Errorf("status output should contain 'Node ID:', got: %s", out)
	}
	if !strings.Contains(out, "Shard 1:") {
		t.Errorf("status output should contain 'Shard 1:', got: %s", out)
	}
	t.Logf("status output:\n%s", out)
}

func TestCLI_Peers(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	dataDir := t.TempDir()

	args := []string{
		"start",
		"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[0]),
		"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
		"--raft-data-dir", dataDir,
		"--raft-sm-type", "pebble",
		"--discovery-method", "static",
		"--raft-peers", fmt.Sprintf("1=127.0.0.1:%d", ports[0]),
		"--raft-shard-id", "1",
		"--raft-replica-id", "1",
		"--server-admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, ca.tlsFlags(t)...)

	startNode(t, binary, args, "[node1] ")
	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
	waitForAdmin(t, ca.Pool, adminPorts[0], 30*time.Second)

	adminCert, adminKey := ca.boundAdminCert(t, dataDir)

	out, err := runCLI(t, binary, "peers",
		"--address", fmt.Sprintf("127.0.0.1:%d", adminPorts[0]),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", adminCert,
		"--tls-key-file", adminKey)
	if err != nil {
		t.Fatalf("peers command failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "replica") {
		t.Errorf("peers output should contain 'replica', got: %s", out)
	}
	if !strings.Contains(out, "Shard 1") {
		t.Errorf("peers output should contain 'Shard 1', got: %s", out)
	}
	t.Logf("peers output:\n%s", out)
}

func TestCLI_Status_ThreeNode(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(ports)
	nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(ports))
	dataDirs := make([]string, 3)

	for i := range 3 {
		dataDir := t.TempDir()
		dataDirs[i] = dataDir

		args := []string{
			"start",
			"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--raft-data-dir", dataDir,
			"--raft-sm-type", "pebble",
			"--discovery-method", "static",
			"--raft-peers", peersFlag,
			"--raft-member-identities", memberIDs,
			"--raft-shard-id", "1",
			"--raft-replica-id", fmt.Sprintf("%d", i+1),
			"--server-admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
		}
		args = append(args, nodeTLS[i]...)

		prefix := fmt.Sprintf("[node%d] ", i+1)
		startNode(t, binary, args, prefix)
	}

	bootstrapNodes(t, ca, adminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 30*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	// Wait for the auth middleware to become operational (user store
	// SyncRead needs a functioning Raft group with a leader).
	waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	// Generate admin client cert from test CA for CLI commands.
	adminCert, adminKey := ca.boundAdminCert(t, dataDirs[0])

	out, err := runCLI(t, binary, "status",
		"--address", fmt.Sprintf("127.0.0.1:%d", adminPorts[0]),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", adminCert,
		"--tls-key-file", adminKey)
	if err != nil {
		t.Fatalf("status command failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "Shard 1:") {
		t.Errorf("status output should contain 'Shard 1:', got: %s", out)
	}
	t.Logf("3-node status:\n%s", out)
}

func TestCLI_Peers_ThreeNode(t *testing.T) {
	binary := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 3)
	adminPorts := allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	peersFlag := buildPeersFlag(ports)
	nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(ports))
	dataDirs := make([]string, 3)

	for i := range 3 {
		dataDir := t.TempDir()
		dataDirs[i] = dataDir

		args := []string{
			"start",
			"--raft-listen-address", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--raft-data-dir", dataDir,
			"--raft-sm-type", "pebble",
			"--discovery-method", "static",
			"--raft-peers", peersFlag,
			"--raft-member-identities", memberIDs,
			"--raft-shard-id", "1",
			"--raft-replica-id", fmt.Sprintf("%d", i+1),
			"--server-admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--server-grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
		}
		args = append(args, nodeTLS[i]...)

		prefix := fmt.Sprintf("[node%d] ", i+1)
		startNode(t, binary, args, prefix)
	}

	bootstrapNodes(t, ca, adminPorts...)
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 30*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}

	// Wait for the auth middleware to become operational (user store
	// SyncRead needs a functioning Raft group with a leader).
	waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)

	// Generate admin client cert from test CA for CLI commands.
	adminCert, adminKey := ca.boundAdminCert(t, dataDirs[0])

	out, err := runCLI(t, binary, "peers",
		"--address", fmt.Sprintf("127.0.0.1:%d", adminPorts[0]),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", adminCert,
		"--tls-key-file", adminKey)
	if err != nil {
		t.Fatalf("peers command failed: %v\n%s", err, out)
	}
	// Should list all 3 replicas.
	for i := range 3 {
		expected := fmt.Sprintf("replica %d", i+1)
		if !strings.Contains(out, expected) {
			t.Errorf("peers output should contain %q, got: %s", expected, out)
		}
	}
	t.Logf("3-node peers:\n%s", out)
}

func TestCLI_Status_NoServer(t *testing.T) {
	binary := buildBinary(t)
	_, err := runCLI(t, binary, "status", "--address", "127.0.0.1:1")
	if err == nil {
		t.Fatal("expected non-zero exit when no server is running")
	}
}

func TestCLI_Peers_NoServer(t *testing.T) {
	binary := buildBinary(t)
	_, err := runCLI(t, binary, "peers", "--address", "127.0.0.1:1")
	if err == nil {
		t.Fatal("expected non-zero exit when no server is running")
	}
}

func TestCLI_Help(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "--help")
	if err != nil {
		t.Fatalf("help command failed: %v\n%s", err, out)
	}
	for _, cmd := range []string{"start", "status", "peers", "version"} {
		if !strings.Contains(out, cmd) {
			t.Errorf("help output missing command %q", cmd)
		}
	}
}

func TestCLI_Start_Help(t *testing.T) {
	binary := buildBinary(t)
	out, err := runCLI(t, binary, "start", "--help")
	if err != nil {
		t.Fatalf("start help failed: %v\n%s", err, out)
	}
	expectedFlags := []string{
		"--raft-listen-address", "--raft-raft-address", "--raft-data-dir", "--raft-deployment-id",
		"--raft-sm-type", "--discovery-method", "--raft-peers", "--raft-shard-id", "--raft-replica-id",
		"--discovery-multicast-secret", "--discovery-dns-domain", "--server-admin-port",
		"--tls-ca-file", "--tls-cert-file", "--tls-key-file",
	}
	for _, flag := range expectedFlags {
		if !strings.Contains(out, flag) {
			t.Errorf("start help missing flag %q", flag)
		}
	}
}
