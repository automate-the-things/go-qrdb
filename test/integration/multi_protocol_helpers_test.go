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

// multi_protocol_helpers_test.go generalizes drain_test.go's single-purpose
// drainNode/drainProtocol fixture into a reusable harness every CLI-binary,
// multi-protocol, table-driven test in this package can share: one
// multiProtoNode serves REST, gRPC, QUIC, MCP, and Unix simultaneously with
// auth enabled, TLS configured, and a passphrase-strategy system barrier
// already initialized and unsealed, so KV/database data-plane commands work
// immediately over any of the five transports. See
// test/integration/CLAUDE.md and drain_test.go's TestAdminDrain_PerProtocol
// for the convention this harness implements.
package integration_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// multiProtocol describes a single CLI-selectable transport target. scheme
// is the URL scheme the qrdb CLI's --server flag expects to select this
// transport (see cmd/qrdb/root.go's schemePrefixes).
type multiProtocol struct {
	name   string
	scheme string
}

// multiProtocols is the canonical set of CLI-selectable transports every
// multi-protocol table-driven test in this package loops over. It mirrors
// drainProtocol's set in drain_test.go, the reference model for this
// convention (test/integration/CLAUDE.md).
var multiProtocols = []multiProtocol{
	{name: "rest", scheme: "https"},
	{name: "grpc", scheme: "grpcs"},
	{name: "quic", scheme: "quics"},
	{name: "mcp", scheme: "mcp"},
	{name: "unix", scheme: "unix"},
}

// multiProtoNode holds the connection details for a single-node qrdbd
// serving every transport with an already-unsealed, passphrase-keyed system
// barrier. It is the shared fixture every kv/database multi-protocol CLI
// test in this batch boots once (via startMultiProtocolNode) and reuses
// across its per-protocol subtests.
type multiProtoNode struct {
	cli          string
	ca           *testCA
	dataDir      string
	backupKeyDir string
	clientCert   string
	clientKey    string
	unixSocket   string
	restPort     int
	grpcPort     int
	mcpPort      int
	quicPort     int
	passphrase   string

	// proc is the node's process when its fixture retains it: a fixture whose
	// node restarts (startTenantEntitlementNode, startMultiProtocolNodeWithConfig),
	// which also keeps bin and startArgs for restart, or
	// startMultiProtocolCluster, for a test that stops the node.
	bin       string
	startArgs []string
	proc      *exec.Cmd

	// clusterPeers are the other nodes of the node's cluster fixture
	// (startMultiProtocolClusterWithNodeConfig); a stalled startAgain dumps
	// their goroutines with its own (dumpClusterStacks). Empty for a
	// single-node fixture.
	clusterPeers []*multiProtoNode

	// clusterRestPorts are the admin ports of every node of the node's
	// cluster (startMultiProtocolCluster), where restart waits for a leader.
	clusterRestPorts []int

	// log is the node's daemon output, from its first start and every
	// startAgain, when its fixture keeps one (startMultiProtocolCluster); a
	// test reads it for the feature gate's activation lines
	// (waitForFeatureActive). Nil elsewhere.
	log *nodeLog

	// configPath is the daemon's --config file when the fixture wrote one
	// (startMultiProtocolNodeWithConfig); a test rewrites it before restart
	// to restart the node under another setting.
	configPath string

	// strictSeparation marks a node under strict separation of duties, whose
	// system admin holds no data permission (startStrictSeparationNode).
	strictSeparation bool

	// systemSOCert and systemSOKey are the system Security Officer's login
	// the ceremony enrolled on a strict separation node (systemSOUser).
	systemSOCert, systemSOKey string
}

// restart stops the node and relaunches it with the same start arguments,
// unseals its system barrier with its passphrase and waits until every
// transport serves again. Only a fixture that retained its process can
// restart; any other fails the test.
func (n *multiProtoNode) restart(t *testing.T, prefix string) {
	t.Helper()
	n.stop(t)
	n.startAgain(t, prefix)
}

// stop stops the node's retained process; startAgain brings it back.
func (n *multiProtoNode) stop(t *testing.T) {
	t.Helper()
	if n.proc == nil || n.bin == "" {
		t.Fatal("restart: this node's fixture did not retain its process")
	}
	stopNode(t, n.proc, 15*time.Second)
}

// startAgain starts a node that stop stopped, unseals it and waits until every
// transport serves. A cluster node (clusterRestPorts set) waits for a leader
// anywhere in the cluster: a follower leads no shard of its own.
func (n *multiProtoNode) startAgain(t *testing.T, prefix string) {
	t.Helper()
	var tee []io.Writer
	if n.log != nil {
		tee = append(tee, n.log)
	}
	n.proc = startNode(t, n.bin, n.startArgs, prefix, tee...)

	waitForBarrierStatusReachable(t, n.ca, n.restPort, 90*time.Second)
	n.unsealOrDumpCluster(t)
	waitForHealthy(t, n.dataDir, 60*time.Second)
	waitForAdmin(t, n.ca.Pool, n.restPort, 90*time.Second)
	leaderPorts := []int{n.restPort}
	if len(n.clusterRestPorts) > 0 {
		leaderPorts = n.clusterRestPorts
	}
	waitForLeaderViaAdmin(t, n.ca, leaderPorts, 60*time.Second)
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}
}

// unsealOrDumpCluster unseals a restarted node with the client and budget of
// unsealOnlyBarrierWithSecret. When the unseal fails, it first dumps the
// goroutines of the node and of every cluster peer (dumpClusterStacks), so a
// stalled boot leaves each node's stacks in its log, then fails the test.
func (n *multiProtoNode) unsealOrDumpCluster(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), barrierBootTimeout)
	defer cancel()
	client := mtlsHTTPClient(t, n.ca, barrierBootTimeout)
	statusClient := mtlsHTTPClient(t, n.ca, 5*time.Second)
	if err := unsealInitializedBarrier(ctx, client, statusClient, n.restPort, []byte(n.passphrase)); err != nil {
		dumpClusterStacks(t, append([]*multiProtoNode{n}, n.clusterPeers...)...)
		t.Fatalf("unsealOnlyBarrierWithSecret: %v", err)
	}
}

// dumpClusterStacks sends SIGQUIT to every node whose process still runs and
// waits, at most 5 s each, for it to exit: the Go runtime writes every
// goroutine's stack to the node's stderr, which reaches the node's log. A
// node that does not exit in time is left for the test's cleanup to kill.
func dumpClusterStacks(t *testing.T, nodes ...*multiProtoNode) {
	t.Helper()
	for _, n := range nodes {
		if n == nil || n.proc == nil || n.proc.Process == nil || n.proc.ProcessState != nil {
			continue
		}
		if err := n.proc.Process.Signal(syscall.SIGQUIT); err != nil {
			t.Logf("dumpClusterStacks: node on admin port %d: SIGQUIT: %v", n.restPort, err)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := spawnedDaemon(t, n.proc).WaitContext(ctx)
		cancel()
		t.Logf("dumpClusterStacks: node on admin port %d dumped its goroutines (exit: %v)", n.restPort, err)
	}
}

// portFor returns the TCP/UDP port serving the given named protocol ("rest",
// "grpc", "mcp", "quic"). "unix" has no port -- see serverURLFor.
func (n *multiProtoNode) portFor(proto string) int {
	switch proto {
	case "rest":
		return n.restPort
	case "grpc":
		return n.grpcPort
	case "mcp":
		return n.mcpPort
	case "quic":
		return n.quicPort
	default:
		return 0
	}
}

// serverURLFor returns the --server value that selects the given protocol
// against this node.
func (n *multiProtoNode) serverURLFor(proto multiProtocol) string {
	if proto.name == "unix" {
		return "unix://" + n.unixSocket
	}
	return fmt.Sprintf("%s://127.0.0.1:%d", proto.scheme, n.portFor(proto.name))
}

// cliArgsFor returns the root-level qrdb CLI flags that select the given
// protocol and present the admin mTLS identity (CN=admin, OU=system) every
// transport in this harness authorizes as Owner platform-wide.
func (n *multiProtoNode) cliArgsFor(proto multiProtocol) []string {
	return []string{
		"--server", n.serverURLFor(proto),
		"--ca-file", n.ca.CertPath,
		"--cert-file", n.clientCert,
		"--key-file", n.clientKey,
		"--timeout", "20s",
	}
}

// runCLIProto runs the qrdb client CLI against the node over the given
// protocol, prepending cliArgsFor(proto) to args. It never mutates or
// aliases the node's backing connection-arg slices across calls.
func runCLIProto(t *testing.T, node *multiProtoNode, proto multiProtocol, args ...string) (string, error) {
	t.Helper()
	full := append(append([]string{}, node.cliArgsFor(proto)...), args...)
	return runCLI(t, node.cli, full...)
}

// writeMultiProtocolSealConfig writes a daemon YAML config enabling the seal
// barrier with the passphrase strategy. A node booted with this config comes
// up in the pre-host sealed window and must be initialized and unsealed
// (see initAndUnsealBarrier) before the Raft host, and therefore every other
// transport, starts serving. extraYAML, when non-empty, is appended as further
// top-level sections (any but seal).
func writeMultiProtocolSealConfig(t *testing.T, extraYAML string) string {
	t.Helper()
	yaml := "seal:\n  enabled: true\n  strategy: passphrase\n" + extraYAML
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "qrdbd.yaml")
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatalf("writeMultiProtocolSealConfig: %v", err)
	}
	return cfgPath
}

// startMultiProtocolNode boots a single-node qrdbd with every transport
// enabled (REST, gRPC, QUIC, MCP, Unix), authentication on, TLS configured,
// and a passphrase-strategy system barrier initialized and unsealed, so
// data-plane commands (kv, database) work immediately over any of the 5
// transports. It blocks until the node is healthy, has won leadership over
// the REST admin port, and every transport is confirmed serving via a live
// CLI round trip, then returns a handle with everything a per-protocol
// subtest needs.
//
// It runs raft.sm_type: mvcc (see startMultiProtocolNodeWithSM), which is
// what every MVCC-dependent command (kv get --at-revision, kv restore, ...)
// requires.
func startMultiProtocolNode(t *testing.T) *multiProtoNode {
	t.Helper()
	return startMultiProtocolNodeWithSM(t, "mvcc")
}

// startStrictSeparationNode is startMultiProtocolNode under strict separation
// of duties (auth.separation_of_duties: true), the posture in which only a
// tenant SO grants the so role and the SO must differ from the first admin.
func startStrictSeparationNode(t *testing.T) *multiProtoNode {
	t.Helper()
	return startMultiProtocolNodeWithConfig(t, "mvcc", strictSeparationYAML)
}

// startStrictSeparationNodeWithoutSO starts a strict separation node whose
// ceremony names no system SO: the SO is optional in both postures, and
// such a node boots and serves but refuses its system Admin the
// SO-exclusive operations (#1129).
func startStrictSeparationNodeWithoutSO(t *testing.T) *multiProtoNode {
	t.Helper()
	return startMultiProtocolNodeWithSO(t, "mvcc", strictSeparationYAML, false)
}

// strictSeparationYAML is the daemon config fragment for strict separation of
// duties; startMultiProtocolNodeWithConfig marks a node booted with it.
const strictSeparationYAML = "auth:\n  separation_of_duties: true\n"

// systemSOUser is the system Security Officer a strict separation node's
// ceremony enrols, by a presented certificate under the system tenant.
const systemSOUser = "secofficer"

// startMultiProtocolNodeWithSM is startMultiProtocolNode parameterized on the
// daemon's state machine type. smType is passed as the "--sm" flag value; an
// empty smType omits the flag entirely so the daemon boots under its own
// default (raft.sm_type: pebble -- see cmd/qrdbd/start.go), which is what the
// default-state-machine MVCC-refusal coverage
// (kv_restore_default_sm_cli_test.go) needs: those tests must run against
// the actual out-of-the-box default, not merely an explicit "--sm pebble"
// that could silently drift from it.
//
// This node's TLS comes from ca.tlsFlags, a bring-your-own leaf certificate
// signed by the test's OWN CA -- the daemon never holds that CA's private
// key, so s.ceremonyCA is nil. qrdb init supports that directly
// (go-qrdb#548): with no CeremonyCA it does not self-issue a TLS
// certificate, pinning the operator's own configured leaf instead, and the
// bring-your-own-certificate admin-credential path (initAndUnsealBarrier's
// admin_cert_pem) needs no CA at all -- the test's own CA plays the
// operator's CA, present in ca's client-CA trust pool.
func startMultiProtocolNodeWithSM(t *testing.T, smType string) *multiProtoNode {
	t.Helper()
	return startMultiProtocolNodeWithArgs(t, smType)
}

// startMultiProtocolNodeWithArgs is startMultiProtocolNodeWithSM generalized
// to accept extra daemon flags (for example "--cluster-join-enabled"), so a
// test for a command needing one more daemon flag than the baseline harness
// provides does not need its own, mostly-duplicate node bootstrap.
func startMultiProtocolNodeWithArgs(t *testing.T, smType string, extraArgs ...string) *multiProtoNode {
	t.Helper()
	return startMultiProtocolNodeWithConfig(t, smType, "", extraArgs...)
}

// startMultiProtocolNodeWithConfig is startMultiProtocolNodeWithArgs with
// extraYAML appended to the daemon's config file, for a setting that has no
// daemon flag (see writeMultiProtocolSealConfig).
func startMultiProtocolNodeWithConfig(t *testing.T, smType, extraYAML string, extraArgs ...string) *multiProtoNode {
	t.Helper()
	return startMultiProtocolNodeWithSO(t, smType, extraYAML, strings.Contains(extraYAML, strictSeparationYAML), extraArgs...)
}

// startMultiProtocolNodeWithSO is startMultiProtocolNodeWithConfig with the
// system SO's enrolment chosen by the caller: a strict separation node's
// ceremony names one only when enrollSO is set, since the SO is optional in
// both postures (startStrictSeparationNodeWithoutSO, whose ceremony carries
// no SO field at all). A node outside strict separation keeps the harness's
// default system SO, whatever enrollSO says.
func startMultiProtocolNodeWithSO(t *testing.T, smType, extraYAML string, enrollSO bool, extraArgs ...string) *multiProtoNode {
	t.Helper()

	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()
	cfgPath := writeMultiProtocolSealConfig(t, extraYAML)

	// Unix socket paths are limited to ~108 bytes by the kernel and
	// t.TempDir() can exceed that, so place the socket under a short,
	// unique /tmp path (matches drainNode's identical rationale).
	sockDir, err := os.MkdirTemp("", "qrdb-mp-")
	if err != nil {
		t.Fatalf("startMultiProtocolNodeWithSM: socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	unixSocket := filepath.Join(sockDir, "qrdbd.sock")

	// The built-in "software" key-wrap provider confines every key file to
	// one configured directory (go-qrdb security review,
	// backup-encrypt-default #B4); every encrypted-backup test against
	// this harness needs it configured, kept separate from --data-dir like
	// production.
	backupKeyDir := t.TempDir()

	// The tenant DEK keyring resolves its default key reference through the
	// same provider, from its own key directory (tenant-dek/engineering.md,
	// Composition); every dek CLI test against this harness needs the
	// "system" tenant's key file there.
	dekKeyDir := t.TempDir()
	writeDEKKeyFile(t, dekKeyDir, "system")

	// The REST, gRPC, QUIC and MCP ports are left to StartReady, which
	// reserves them and, if another process takes one before qrdbd binds it,
	// starts the node again on fresh ones. The Raft port is the test's: every
	// peer names it.
	raftPorts := allocatePorts(t, 1)

	const passphrase = "multi-protocol-harness-passphrase"

	args := []string{
		"start",
		"--config", cfgPath,
		"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[0]),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[0]),
		"--data-dir", dataDir,
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", raftPorts[0]),
		"--shard-id", "1",
		"--replica-id", "1",
		"--auth-enabled",
		// Enable every transport the multi-protocol tests target.
		"--enable-rest",
		"--enable-grpc",
		"--enable-quic",
		"--enable-mcp",
		"--enable-unix", "--unix-socket-path", unixSocket,
		"--backup-key-dir", backupKeyDir,
		"--dek-key-dir", dekKeyDir,
	}
	if smType != "" {
		args = append(args, "--sm", smType)
	}
	args = append(args, extraArgs...)
	args = append(args, ca.tlsFlags(t)...)

	// The barrier subsystem runs a pre-host sealed-window REST listener
	// (unauthenticated by design -- the secret itself is the
	// authorization) that must be initialized and unsealed before the Raft
	// host, and therefore every other transport, comes up. Reaching it is
	// the node's readiness; a node that exits first fails the wait at once.
	adminCert, _, _ := ca.adminIdentity(t, t.TempDir())
	proc := startNodeReady(t, bin, args, fmt.Sprintf("[multi-proto sm=%s] ", smType), func(d *qrdbdharness.Daemon) error {
		port, err := flagPort(d.Cmd().Args, "--admin-port")
		if err != nil {
			return err
		}
		return d.WaitForHTTPUp(fmt.Sprintf("https://127.0.0.1:%d/v1/barrier/status", port), ca.Pool, &adminCert, 90*time.Second)
	})
	args = proc.Args[1:]
	restPort := mustFlagPort(t, args, "--admin-port")
	grpcPort := mustFlagPort(t, args, "--grpc-port")
	quicPort := mustFlagPort(t, args, "--quic-port")
	mcpPort := mustFlagPort(t, args, "--mcp-port")
	// Strict separation keeps the SO-exclusive operations to a system SO
	// (#1128), which is optional. A strict node with enrollSO set names one
	// in its ceremony by a presented certificate, which the harness keeps
	// whether or not the ceremony's reply arrives. A strict node without
	// enrollSO runs the no-SO ceremony (initAndUnsealBarrierWithoutSO): no
	// so_username/so_cert_pem field reaches /v1/ceremony/initialize, so the
	// daemon boots with no SO holder at all. A node outside strict separation
	// keeps the harness's default system SO (initAndUnsealBarrierWith).
	strict := strings.Contains(extraYAML, strictSeparationYAML)
	var systemSO *qrdbdharness.KeyPair
	var clientCert, clientKey string
	switch {
	case strict && enrollSO:
		systemSO = ca.issue(t, t.TempDir(), qrdbdharness.WithSubject(systemSOUser, "system"))
		soCeremony := map[string]any{"so_username": systemSOUser, "so_cert_pem": mustReadFile(t, systemSO.CertPath)}
		clientCert, clientKey = initAndUnsealBarrierWith(t, ca, restPort, passphrase, soCeremony)
	case strict:
		clientCert, clientKey = initAndUnsealBarrierWithoutSO(t, ca, restPort, passphrase, nil)
	default:
		clientCert, clientKey = initAndUnsealBarrierWith(t, ca, restPort, passphrase, nil)
	}

	waitForHealthy(t, dataDir, 60*time.Second)
	waitForAdmin(t, ca.Pool, restPort, 90*time.Second)
	waitForLeaderViaAdmin(t, ca, []int{restPort}, 60*time.Second)

	n := &multiProtoNode{
		cli:          cli,
		ca:           ca,
		dataDir:      dataDir,
		backupKeyDir: backupKeyDir,
		clientCert:   clientCert,
		clientKey:    clientKey,
		unixSocket:   unixSocket,
		restPort:     restPort,
		grpcPort:     grpcPort,
		mcpPort:      mcpPort,
		quicPort:     quicPort,
		passphrase:   passphrase,
		bin:          bin,
		startArgs:    args,
		proc:         proc,
		configPath:   cfgPath,

		strictSeparation: strict,
	}
	if systemSO != nil {
		n.systemSOCert, n.systemSOKey = systemSO.CertPath, systemSO.KeyPath
	}

	// Confirm every transport is actually serving (not just that its
	// listener socket is bound) by round-tripping a real read-only CLI
	// command over each one before handing the node to callers.
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}

	return n
}

// adminCSRArgsForTenant generates a fresh local key/CSR for a throwaway
// admin account named adminUsername (via "ca csr", pure local keygen) and
// returns the "tenant create" flags that name it as the tenant's first
// admin: a tenant is created with its first admin, or not at all, so every
// "tenant create" call in this package needs these two flags.
func adminCSRArgsForTenant(t *testing.T, node *multiProtoNode, proto multiProtocol, adminUsername string) []string {
	t.Helper()
	csrDir := t.TempDir()
	out, err := runCLIProto(t, node, proto, "ca", "csr", "--username", adminUsername, "--out", csrDir)
	if err != nil {
		t.Fatalf("[%s] ca csr for tenant admin %s: %v\noutput: %s", proto.name, adminUsername, err, out)
	}
	return []string{"--admin-username", adminUsername, "--admin-csr", filepath.Join(csrDir, "csr.pem")}
}

// adminBYOCArgsForTenant mints a foreign CA and a certificate under it for
// adminUsername in tenantID (CN=adminUsername, OU=tenantID) and returns the
// "tenant create" flags that bring that certificate as the first admin, with
// the CA as the tenant's trust anchor, plus the certificate's and key's
// paths for logging in as that admin.
//
// A self-managed dedicated tenant's CA is sealed at create, so its pending
// admin's CSR can be signed only by the cluster CA. The multiProtoNode
// harness serves bring-your-own TLS and so has no cluster CA: it refuses that
// CSR, as first boot does, and the admin brings its own certificate instead.
func adminBYOCArgsForTenant(t *testing.T, tenantID, adminUsername string) (args []string, leaf *qrdbdharness.KeyPair) {
	t.Helper()
	foreignCA, leaf := adminBYOCForTenant(t, tenantID, adminUsername)
	return []string{
		"--admin-username", adminUsername,
		"--admin-cert", leaf.CertPath,
		"--trust-anchors", foreignCA.CertPath,
	}, leaf
}

// adminBYOCFieldsForTenant is adminBYOCArgsForTenant for a POST /v1/tenants
// body: the admin_username, admin_cert_pem and trust_anchors_pem fields that
// name the tenant's first admin by a certificate of its own. The caller adds
// the tenant's id, name and isolation fields.
func adminBYOCFieldsForTenant(t *testing.T, tenantID, adminUsername string) (fields map[string]interface{}, leaf *qrdbdharness.KeyPair) {
	t.Helper()
	foreignCA, leaf := adminBYOCForTenant(t, tenantID, adminUsername)
	return map[string]interface{}{
		"admin_username":    adminUsername,
		"admin_cert_pem":    string(leaf.CertPEM),
		"trust_anchors_pem": string(foreignCA.CertPEM),
	}, leaf
}

// adminBYOCForTenant mints a first admin's certificate for tenantID from a
// CA of the tenant's own, which the tenant create names as its trust anchor.
func adminBYOCForTenant(t *testing.T, tenantID, adminUsername string) (foreignCA *testCA, leaf *qrdbdharness.KeyPair) {
	t.Helper()
	foreignCA = generateTestCA(t)
	return foreignCA, foreignCA.issue(t, t.TempDir(), qrdbdharness.WithSubject(adminUsername, tenantID))
}

// selfManagedDedicated reports whether a tenant of isolationType, created
// with or without --barrier-auto-unseal, is a dedicated tenant whose barrier
// -- and so its CA -- is sealed at create.
func selfManagedDedicated(isolationType string, autoUnseal bool) bool {
	switch isolationType {
	case "barrier", "volume", "raft":
		return !autoUnseal
	}
	return false
}

// waitForCLIProtoReady polls the given protocol with a lightweight
// read-only CLI command ("kv exists", an ordinary KVServicer.Get -- see
// cmd/qrdb/kv.go's newKVExistsCmd) until it succeeds or the timeout elapses.
//
// This deliberately does NOT use "kv revision": CurrentRevision is an
// MVCC-only query (MVCCRevisionQuery) that a raft.sm_type: pebble shard
// refuses with *MVCCBackendRequiredError, so it would never succeed against
// a startMultiProtocolNodeWithSM(t, "pebble") node and this readiness probe
// would spin until timeout on every non-MVCC harness. "kv exists" round-trips
// the transport and the service/engine layer identically on every state
// machine.
func waitForCLIProtoReady(t *testing.T, node *multiProtoNode, proto multiProtocol, timeout time.Duration) {
	t.Helper()
	var lastOut string
	var lastErr error
	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		lastOut, lastErr = runCLIProto(t, node, proto, "kv", "exists", "__multi_proto_ready_probe__")
		// Under strict separation of duties the system admin holds no data
		// permission: the transport serving is its RBAC refusal.
		return lastErr == nil || (node.strictSeparation && strings.Contains(lastOut, "permission denied"))
	}) {
		return
	}
	t.Fatalf("[%s] timed out after %v waiting for transport to serve requests: %v\noutput: %s",
		proto.name, timeout, lastErr, lastOut)
}

// selfIssuedCANode is a single-node qrdbd booted with NO --tls-* flags, so it
// self-generates and retains its own cluster CA (Key A) in its data
// directory, with every transport enabled and a full `qrdb init` ceremony
// already completed -- barrier unsealed, CA minted, admin cert and default
// roles created. It embeds *multiProtoNode so every existing
// runCLIProto-based test helper works unmodified against it.
//
// This is the one harness in the package that can sign member-side CSR
// joins at all: --cluster-join-enabled only starts the join listener/route
// when the daemon holds the cluster CA's own private key
// (cmd/qrdbd/start.go calls AdminService.SetClusterJoinTokenStore only
// inside its `svcNode.ClusterCAProv != nil` branch), which a BYO-TLS node
// (bundle.ExplicitTLS, every other harness in this package) never does --
// see TestAdminJoinToken_CLI_BYOTLSRefusal, which proves the typed refusal
// that gives this node its reason to exist.
type selfIssuedCANode struct {
	*multiProtoNode

	// leafCertPath is the node's own TLS leaf certificate (node-cert.pem),
	// the SAME certificate presented by every transport listener on this
	// node, including the admin HTTPS listener adminURL names. Its SPKI pin
	// (spkipin.ComputeSPKIPin) is what a joining node's
	// --bootstrap-spki-pin / --bootstrap-addr (trust-anchor fetch) and
	// --bootstrap-join-url (CSR submission) both pin against.
	leafCertPath string

	// adminURL is this node's admin HTTPS base URL (the SPKI/Direct join
	// route, /v1/enroll/join, lives on it) -- what a real joining node's
	// --bootstrap-addr / --bootstrap-join-url dial, and what this package's
	// own clusterenroll.JoinCSRHTTP calls dial directly without spawning a
	// second process.
	adminURL string
}

// startSelfIssuedCAMultiProtocolNode boots a single-node qrdbd with every
// transport enabled (REST, gRPC, QUIC, MCP, Unix), NO --tls-* flags (so the
// daemon self-generates and retains its own cluster CA -- see
// selfIssuedCANode's doc comment), and --cluster-join-enabled. It drives the
// real CLI binary through the canonical bootstrap sequence -- `barrier init
// --barrier-strategy none` to clear the sealed window, then a full `qrdb
// init` ceremony -- exactly as officer_ceremony_cli_test.go's
// TestCLI_Init_PassphraseHappyPath does for a single-transport node, then
// confirms every one of the 5 transports is live before returning.
func startSelfIssuedCAMultiProtocolNode(t *testing.T) *selfIssuedCANode {
	t.Helper()

	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	dataDir := t.TempDir()
	cfgPath := writeSealYAML(t, "seal:\n  enabled: true\n  strategy: none\n")

	l := allocateMultiProtoListeners(t, "qrdb-sica-")
	// Deliberately no --tls-*: see selfIssuedCANode's doc comment.
	args := append(l.startArgs(cfgPath, dataDir, fmt.Sprintf("1=%s", l.raftAddr()), 1), "--cluster-join-enabled")
	startNode(t, bin, args, "[self-issued-ca] ")

	caPath := filepath.Join(dataDir, "ca.pem")
	leafCertPath := filepath.Join(dataDir, "node-cert.pem")
	credDir := t.TempDir()
	adminCertPath := filepath.Join(credDir, "admin-cert.pem")
	adminKeyPath := filepath.Join(credDir, "admin-key.pem")
	waitForFile(t, caPath, 30*time.Second)
	waitForFile(t, leafCertPath, 30*time.Second)

	// loadDaemonCA (barrier_cli_test.go) adopts the self-issued CA the daemon
	// wrote into dataDir. ca-key.pem is still on disk here: the daemon removes
	// it only once confirmClusterCAPersisted (cmd/qrdbd/clusterca.go) has the
	// key durably in the system store, which needs the barrier the `qrdb init`
	// below brings up.
	ca := loadDaemonCA(t, dataDir)

	adminURL := l.adminURL()
	noAuthArgs := []string{"--server", adminURL, "--transport", "rest", "--ca-file", caPath, "--timeout", "20s"}
	adminArgs := append(append([]string{}, noAuthArgs...), "--cert-file", adminCertPath, "--key-file", adminKeyPath)

	// The sealed-window listener is REST-only and unauthenticated by
	// design -- see officer_ceremony_cli_test.go's restArgsNoAuth doc
	// comment -- so the bootstrap ceremony below always drives it over
	// REST, regardless of which transports the fully-booted host will
	// later serve. `qrdb init` is the only system bootstrap (go-qrdb#548):
	// one call brings the barrier up and issues the admin credential.
	pollUntilSealedListenerUp(t, cli, noAuthArgs, 30*time.Second)
	bootAdminIdentityVia(t, cli, noAuthArgs, "SOPIN-selfissued-1", "USERPIN-selfissued-1",
		adminCertPath, adminKeyPath, "", "--barrier-strategy", "none")

	waitForHealthy(t, dataDir, 60*time.Second)
	pollUntilCLISucceeds(t, cli, adminArgs, 60*time.Second)

	n := &multiProtoNode{
		cli:        cli,
		ca:         ca,
		dataDir:    dataDir,
		clientCert: adminCertPath,
		clientKey:  adminKeyPath,
		unixSocket: l.unixSocket,
		restPort:   l.restPort,
		grpcPort:   l.grpcPort,
		mcpPort:    l.mcpPort,
		quicPort:   l.quicPort,
	}

	// Confirm every transport is actually serving before handing the node
	// to callers, exactly as startMultiProtocolNodeWithSM does.
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}

	return &selfIssuedCANode{multiProtoNode: n, leafCertPath: leafCertPath, adminURL: adminURL}
}

// startSelfIssuedCAMultiProtocolNodeWithConfig boots a single raft node like
// startMultiProtocolNodeWithConfig -- passphrase-strategy system barrier,
// extraYAML appended to the config, extraArgs on the command line, a backup
// key directory, every transport -- but with no --tls-* files, so qrdbd
// self-issues its cluster CA and the node has a ceremony CA a tenant's
// holder enrolment can sign with (an operator-TLS node has none and refuses
// with "ceremony: CA not initialized"). The returned node carries what
// stop, restart and a boot restore need.
func startSelfIssuedCAMultiProtocolNodeWithConfig(t *testing.T, extraYAML string, extraArgs ...string) *multiProtoNode {
	t.Helper()

	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	dataDir := t.TempDir()
	cfgPath := writeMultiProtocolSealConfig(t, extraYAML)
	backupKeyDir := t.TempDir()
	dekKeyDir := t.TempDir()
	writeDEKKeyFile(t, dekKeyDir, "system")
	const passphrase = "multi-protocol-harness-passphrase"

	l := allocateMultiProtoListeners(t, "qrdb-sicb-")
	// Deliberately no --tls-*: the node self-issues its CA (see above).
	args := append(l.startArgs(cfgPath, dataDir, fmt.Sprintf("1=%s", l.raftAddr()), 1),
		"--backup-key-dir", backupKeyDir, "--dek-key-dir", dekKeyDir)
	args = append(args, extraArgs...)
	proc := startNode(t, bin, args, "[self-issued-ca raft] ")

	// The daemon's ca-key.pem is on disk until the barrier below is unsealed
	// (loadDaemonCA's doc comment), so the harness CA can sign with it.
	ca := loadDaemonCA(t, dataDir)
	waitForBarrierStatusReachable(t, ca, l.restPort, 90*time.Second)
	clientCert, clientKey := initAndUnsealBarrierWith(t, ca, l.restPort, passphrase, nil)
	waitForHealthy(t, dataDir, 60*time.Second)
	waitForAdmin(t, ca.Pool, l.restPort, 90*time.Second)
	waitForLeaderViaAdmin(t, ca, []int{l.restPort}, 60*time.Second)

	n := &multiProtoNode{
		cli:          cli,
		ca:           ca,
		dataDir:      dataDir,
		backupKeyDir: backupKeyDir,
		clientCert:   clientCert,
		clientKey:    clientKey,
		unixSocket:   l.unixSocket,
		restPort:     l.restPort,
		grpcPort:     l.grpcPort,
		mcpPort:      l.mcpPort,
		quicPort:     l.quicPort,
		passphrase:   passphrase,
		bin:          bin,
		startArgs:    args,
		proc:         proc,
		configPath:   cfgPath,
	}
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}
	return n
}

// multiProtoListeners is one node's listener set for a node that serves
// every transport: the Raft and QUIC (UDP) ports, the admin (REST), gRPC and
// MCP (TCP) ports, and a Unix socket under a short private directory.
type multiProtoListeners struct {
	raftPort, quicPort, restPort, grpcPort, mcpPort int
	unixSocket                                      string
}

// allocateMultiProtoListeners allocates one node's multiProtoListeners. Unix
// socket paths are limited to ~108 bytes by the kernel and t.TempDir() can
// exceed that -- see startMultiProtocolNodeWithSM's identical rationale -- so
// the socket lives under os.MkdirTemp with sockPrefix.
func allocateMultiProtoListeners(t *testing.T, sockPrefix string) multiProtoListeners {
	t.Helper()
	sockDir, err := os.MkdirTemp("", sockPrefix)
	if err != nil {
		t.Fatalf("allocateMultiProtoListeners: socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	raftPorts := allocatePorts(t, 1)
	quicPorts := allocatePorts(t, 1)
	tcpPorts := allocateTCPPorts(t, 3) // admin (REST), grpc, mcp
	return multiProtoListeners{
		raftPort:   raftPorts[0],
		quicPort:   quicPorts[0],
		restPort:   tcpPorts[0],
		grpcPort:   tcpPorts[1],
		mcpPort:    tcpPorts[2],
		unixSocket: filepath.Join(sockDir, "qrdbd.sock"),
	}
}

// raftAddr is the node's Raft address, the name its join token is minted
// for and its peer_admin_urls entry is keyed by.
func (l multiProtoListeners) raftAddr() string {
	return fmt.Sprintf("127.0.0.1:%d", l.raftPort)
}

// adminURL is the node's admin HTTPS base URL.
func (l multiProtoListeners) adminURL() string {
	return fmt.Sprintf("https://127.0.0.1:%d", l.restPort)
}

// startArgs is the `qrdbd start` command line of an auth-on, every-transport
// member of shard 1. It carries no TLS or join flag: the caller adds
// --cluster-join-enabled for a node that self-issues the cluster CA or
// enrolls through the join path, or --tls-* for one that brings its own
// leaf.
func (l multiProtoListeners) startArgs(cfgPath, dataDir, peers string, replicaID uint64) []string {
	return []string{
		"start",
		"--config", cfgPath,
		"--listen", fmt.Sprintf("0.0.0.0:%d", l.raftPort),
		"--raft-address", l.raftAddr(),
		"--data-dir", dataDir,
		"--sm", "mvcc",
		"--discovery", "static",
		"--peers", peers,
		"--shard-id", "1",
		"--replica-id", fmt.Sprintf("%d", replicaID),
		"--admin-port", fmt.Sprintf("%d", l.restPort),
		"--grpc-port", fmt.Sprintf("%d", l.grpcPort),
		"--auth-enabled",
		"--enable-rest",
		"--enable-grpc",
		"--enable-quic", "--quic-port", fmt.Sprintf("%d", l.quicPort),
		"--enable-mcp", "--mcp-port", fmt.Sprintf("%d", l.mcpPort),
		"--enable-unix", "--unix-socket-path", l.unixSocket,
	}
}

// startSelfIssuedCAMultiProtocolCluster boots a three-node, auth-on cluster
// serving every transport on every node, whose cluster CA the founder
// self-issued -- the shape that gives qrdbd a ceremony CA, which a BYO-TLS
// cluster (startMultiProtocolCluster) has none of, so a Shamir init that
// names its holders inline can issue their certificates.
//
// Shard 1 is founded by two members: node 1 self-issues the cluster CA and
// node 2 brings a leaf that CA signed. Node 3 then follows the production
// join path through the CLI: `admin join-token mint`, a qrdbd started with
// --join, and `admin member add`. Each node runs its own `qrdb init` in its
// sealed window, bringing up its node barrier. Every node shares one host,
// so each carries every peer's admin URL (peer_admin_urls) and its own
// listener ports.
//
// Every returned node authenticates with the founder's bootstrap admin
// certificate, and the "default" volume pool is ready on all three.
func startSelfIssuedCAMultiProtocolCluster(t *testing.T) [3]*multiProtoNode {
	t.Helper()
	bin := buildBinary(t)
	c := startSelfIssuedCAFounders(t, [3]string{bin, bin, bin})
	c.startJoiner()
	c.admitJoiner()

	for _, n := range c.nodes {
		for _, proto := range multiProtocols {
			waitForCLIProtoReady(t, n, proto, 60*time.Second)
		}
	}

	// See startTenantEntitlementSelfManagedCANode: a tenant is placed through
	// the pooled registration path, so the pool must exist and be ready on
	// every node the tenant's groups may land on.
	createVolumePoolCLI(t, c.cli, c.nodes[0].cliArgsFor(multiProtocols[0]), "default")
	adminClient := mtlsHTTPClientFromFiles(t, c.ca, c.adminCertPath, c.adminKeyPath, 15*time.Second)
	waitForVolumePoolReady(t, adminClient, c.listeners[0].restPort, "default", len(c.nodes), 60*time.Second)

	return c.nodes
}

// sicacCluster is a self-issued-CA multi-protocol cluster under
// construction: startSelfIssuedCAFounders brings up its two founders,
// startJoiner starts node 3 with --join and admitJoiner admits it. A test
// that drives node 3's enrolment itself (a refused joiner) stops after
// startJoiner.
type sicacCluster struct {
	t *testing.T
	// bins[i] is the qrdbd binary node i+1 runs.
	bins           [3]string
	cli            string
	listeners      [3]multiProtoListeners
	peerAdminURLs  map[string]string
	bootstrapPorts []int
	dataDirs       [3]string
	peers          string
	// sm, when set, replaces the state machine type every node starts with.
	sm string

	founderIdentity, founderPin, node2Identity string
	adminCertPath, adminKeyPath, caPath        string
	ca                                         *testCA
	// founderInit is the founder's `qrdb init` output.
	founderInit string
	// nodes[2] is nil until admitJoiner.
	nodes [3]*multiProtoNode
}

// joinArgs is a Noise and a join listener for node i, which enables the join
// path: --cluster-join-enabled binds both, and their defaults collide between
// nodes on one host.
func (c *sicacCluster) joinArgs(i int) []string {
	return []string{
		"--cluster-join-enabled",
		"--bootstrap-noise-port", fmt.Sprintf("%d", c.bootstrapPorts[2*i]),
		"--bootstrap-noise-host", "127.0.0.1",
		"--cluster-join-listen-port", fmt.Sprintf("%d", c.bootstrapPorts[2*i+1]),
		"--cluster-join-listen-host", "127.0.0.1",
	}
}

func (c *sicacCluster) baseArgs(i int, peers string) []string {
	c.dataDirs[i] = c.t.TempDir()
	cfgPath := writeSealYAML(c.t, tenantEntitlementYAML("none", c.t.TempDir())+peerAdminURLsYAML(c.peerAdminURLs))
	args := c.listeners[i].startArgs(cfgPath, c.dataDirs[i], peers, uint64(i+1))
	if c.sm != "" {
		for j := 0; j+1 < len(args); j++ {
			if args[j] == "--sm" {
				args[j+1] = c.sm
			}
		}
	}
	return args
}

// bringUp runs node i's `qrdb init` in its sealed window, which is REST-only
// and unauthenticated (see startSelfIssuedCAMultiProtocolNode). The founder
// generates the bootstrap admin credential; every other node binds that same
// certificate, which the replicated store then holds once.
func (c *sicacCluster) bringUp(i int) {
	const soPin, userPin = "SOPIN-sicac", "USERPIN-sicac"
	connArgs := []string{"--server", c.listeners[i].adminURL(), "--transport", "rest", "--ca-file", c.caPath, "--timeout", "20s"}
	pollUntilSealedListenerUp(c.t, c.cli, connArgs, 30*time.Second)
	if i == 0 {
		c.founderInit = bootAdminIdentityVia(c.t, c.cli, connArgs, soPin, userPin, c.adminCertPath, c.adminKeyPath, "",
			"--barrier-strategy", "none")
		return
	}
	bootAdminIdentityVia(c.t, c.cli, connArgs, soPin, userPin, filepath.Join(c.t.TempDir(), "admin-cert.pem"), "", "",
		append([]string{"--admin-cert", c.adminCertPath, "--barrier-strategy", "none"}, systemSOCertArgs(c.t, c.founderInit)...)...)
}

func (c *sicacCluster) nodeFor(i int) *multiProtoNode {
	return &multiProtoNode{
		cli:        c.cli,
		ca:         c.ca,
		dataDir:    c.dataDirs[i],
		clientCert: c.adminCertPath,
		clientKey:  c.adminKeyPath,
		unixSocket: c.listeners[i].unixSocket,
		restPort:   c.listeners[i].restPort,
		grpcPort:   c.listeners[i].grpcPort,
		mcpPort:    c.listeners[i].mcpPort,
		quicPort:   c.listeners[i].quicPort,
	}
}

// startSelfIssuedCAFounders brings up nodes 1 and 2 of a self-issued-CA
// multi-protocol cluster, node i+1 running bins[i], and returns once node 1
// serves the CLI.
func startSelfIssuedCAFounders(t *testing.T, bins [3]string) *sicacCluster {
	t.Helper()
	return startSelfIssuedCAFoundersOn(t, bins, "")
}

// startSelfIssuedCAFoundersOn is startSelfIssuedCAFounders with every node on state machine type sm ("" keeps the default).
func startSelfIssuedCAFoundersOn(t *testing.T, bins [3]string, sm string) *sicacCluster {
	t.Helper()
	c := &sicacCluster{t: t, bins: bins, cli: buildCLIBinary(t), peerAdminURLs: make(map[string]string, 3), sm: sm}
	for i := range c.listeners {
		c.listeners[i] = allocateMultiProtoListeners(t, fmt.Sprintf("qrdb-sicac-%d-", i+1))
		c.peerAdminURLs[c.listeners[i].raftAddr()] = c.listeners[i].adminURL()
	}
	c.bootstrapPorts = allocateTCPPorts(t, 2*len(c.listeners))
	credDir := t.TempDir()
	c.adminCertPath = filepath.Join(credDir, "admin-cert.pem")
	c.adminKeyPath = filepath.Join(credDir, "admin-key.pem")

	// A one-peer static founder runs without a Raft transport and grows only
	// through a restart (TestCluster_OneNodeManagedTLSFounderGrows), so shard
	// 1 is founded by two members, as
	// TestCluster_JoinThroughSurvivingMemberAfterCAGeneratorRemoved founds
	// it: node 1 self-issues the cluster CA and lists node 2, whose identity
	// is fixed up front by a key generated here; node 2 then brings a leaf
	// that CA signs.
	node2Key, node2KeyPEM, node2Identity := generateNodeKeypairAndIdentity(t)
	c.node2Identity = node2Identity
	c.peers = fmt.Sprintf("1=%s,2=%s", c.listeners[0].raftAddr(), c.listeners[1].raftAddr())
	startNode(t, bins[0], append(append(c.baseArgs(0, c.peers), c.joinArgs(0)...),
		"--member-identities", fmt.Sprintf("2=%s", node2Identity)), "[sicac-node1] ")
	c.caPath = filepath.Join(c.dataDirs[0], "ca.pem")
	founderLeaf := filepath.Join(c.dataDirs[0], "node-cert.pem")
	caKeyPath := filepath.Join(c.dataDirs[0], "ca-key.pem")
	waitForFile(t, c.caPath, 30*time.Second)
	waitForFile(t, founderLeaf, 30*time.Second)
	waitForFile(t, caKeyPath, 30*time.Second)
	// ca-key.pem stays on disk until the founder's barrier is up and shard 1
	// has a leader to persist it through -- neither can happen before node 2
	// runs -- so both reads below see it.
	c.ca = loadDaemonCA(t, c.dataDirs[0])
	node2LeafPEM := signCertWithCA(t, c.caPath, caKeyPath, nodeLeafTemplate("node2"), &node2Key.PublicKey)
	c.founderIdentity, c.founderPin = nodeIdentityAndPin(t, founderLeaf)
	c.bringUp(0)

	// Node 2 runs the production cluster-CA path, never BYO TLS: its leaf,
	// the cluster CA certificate and its joined enrollment role sit in its
	// data directory, laid out as a member's own enrolled material is, so it
	// builds the Key A provider and serves every CA operation from the
	// replicated Key A once it unseals. --tls-ca-file would make it a
	// BYO-TLS node with no Key A.
	node2Args := append(c.baseArgs(1, c.peers), "--member-identities", fmt.Sprintf("1=%s", c.founderIdentity))
	caPEM, err := os.ReadFile(c.caPath)
	if err != nil {
		t.Fatalf("startSelfIssuedCAFounders: read %s: %v", c.caPath, err)
	}
	for name, content := range map[string][]byte{
		"ca.pem":               caPEM,
		"node-cert.pem":        node2LeafPEM,
		"node-key.pem":         node2KeyPEM,
		clusterenroll.RoleFile: []byte(clusterenroll.RoleJoined),
	} {
		path := filepath.Join(c.dataDirs[1], name)
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatalf("startSelfIssuedCAFounders: write %s: %v", path, err)
		}
	}
	startNode(t, bins[1], node2Args, "[sicac-node2] ")
	c.bringUp(1)
	waitForHealthy(t, c.dataDirs[0], 60*time.Second)
	waitForHealthy(t, c.dataDirs[1], 60*time.Second)

	c.nodes[0], c.nodes[1] = c.nodeFor(0), c.nodeFor(1)
	waitForCLIProtoReady(t, c.nodes[0], multiProtocols[0], 60*time.Second)
	return c
}

// startJoiner starts node 3 through the production path, all of it through
// the CLI: a join token minted for its Raft address (never a label -- see
// TestCluster_JoinThroughSurvivingMemberAfterCAGeneratorRemoved), then a
// qrdbd started with --join that fetches the anchor and enrolls over the
// founder's SPKI-pinned admin URL. Its output also goes to tee.
func (c *sicacCluster) startJoiner(tee ...io.Writer) {
	t := c.t
	t.Helper()
	const joiner = 2
	joinerAddr := c.listeners[joiner].raftAddr()
	out, err := runCLIProto(t, c.nodes[0], multiProtocols[0], "--output", "json",
		"admin", "join-token", "mint", joinerAddr, "--ttl", "1h")
	if err != nil {
		t.Fatalf("startJoiner: admin join-token mint %s: %v\noutput: %s", joinerAddr, err, out)
	}
	var minted mintJoinTokenCLIResponse
	decodeJSON(t, out, &minted)

	peers := c.peers + fmt.Sprintf(",3=%s", joinerAddr)
	startNode(t, c.bins[joiner], append(append(c.baseArgs(joiner, peers), c.joinArgs(joiner)...),
		"--join",
		"--member-identities", fmt.Sprintf("1=%s,2=%s", c.founderIdentity, c.node2Identity),
		"--bootstrap-join-token-file", writeTokenFile(t, minted.Token),
		"--bootstrap-spki-pin", c.founderPin,
		"--bootstrap-addr", fmt.Sprintf("127.0.0.1:%d", c.listeners[0].restPort),
		"--bootstrap-join-url", c.listeners[0].adminURL(),
	), "[sicac-node3] ", tee...)
}

// admitJoiner waits for node 3's enrolled leaf, admits it with `admin member
// add` and brings its barrier up.
func (c *sicacCluster) admitJoiner() {
	t := c.t
	t.Helper()
	const joiner = 2
	joinerAddr := c.listeners[joiner].raftAddr()
	joinerLeaf := filepath.Join(c.dataDirs[joiner], "node-cert.pem")
	waitForFile(t, joinerLeaf, 30*time.Second)
	waitForFile(t, filepath.Join(c.dataDirs[joiner], "ca.pem"), 30*time.Second)
	joinerIdentity, _ := nodeIdentityAndPin(t, joinerLeaf)

	// Admission comes first: the joiner exits if it sees no leader within
	// its fixed internal budget -- see startJoiningSelfIssuedCANode.
	out, err := runMemberAddWhenAdvertised(t, c.nodes[0], multiProtocols[0], joinerAddr,
		"--shard-id", "1", "--replica-id", "3", "--identity", joinerIdentity)
	if err != nil {
		t.Fatalf("admitJoiner: admin member add %s: %v\noutput: %s", joinerAddr, err, out)
	}
	c.bringUp(joiner)
	waitForHealthy(t, c.dataDirs[joiner], 60*time.Second)
	c.nodes[joiner] = c.nodeFor(joiner)
}

// memberAddUnadvertisedRefusal is the text of featuregate's
// UnsupportedReplicaError: the founder refuses to add a replica on a node
// whose feature advertisement is not yet live.
const memberAddUnadvertisedRefusal = "no live feature advertisement from that node"

// memberAddUnknownReleaseRefusal is the featuregate refusal while a
// committed member (a founder still starting) has neither advertised nor
// recorded its release; it clears once that member's gate starts.
const memberAddUnknownReleaseRefusal = "cannot be established"

// memberAddUnannouncedCandidateRefusal is the gate's refusal of a
// system-shard add for an address with no live advertisement at all
// (featuregate.UnannouncedCandidateError): a joiner whose enrolment lease
// is not yet published is refused this way until it is.
const memberAddUnannouncedCandidateRefusal = "announces its release"

// runMemberAddWhenAdvertised runs `admin member add` with args through node
// over proto, acting as the operator who retries the featuregate refusals
// until the joiner advertises and every member's release is established.
// Advertisements refresh every featuregate.DefaultRefreshInterval, so it
// retries those refusals alone for
// twelve intervals, polling five times per interval, and returns any other
// outcome at once.
func runMemberAddWhenAdvertised(t *testing.T, node *multiProtoNode, proto multiProtocol, args ...string) (string, error) {
	t.Helper()
	cmd := append([]string{"admin", "member", "add"}, args...)
	var out string
	var err error
	pollUntil(12*featuregate.DefaultRefreshInterval, featuregate.DefaultRefreshInterval/5, func() bool {
		out, err = runCLIProto(t, node, proto, cmd...)
		if err == nil || (!strings.Contains(out, memberAddUnadvertisedRefusal) &&
			!strings.Contains(out, memberAddUnknownReleaseRefusal) &&
			!strings.Contains(out, memberAddUnannouncedCandidateRefusal)) {
			return true
		}
		t.Logf("[%s] %s refused until the joiner and every member advertise, retrying: %s", proto.name, strings.Join(cmd, " "), strings.TrimSpace(out))
		return false
	})
	return out, err
}
