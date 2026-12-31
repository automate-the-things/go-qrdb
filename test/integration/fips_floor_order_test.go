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

// Start order of the cluster isolation floor (row separation-of-duties,
// #1728, plan slice 5), on real qrdbd processes:
//
//   - A node activates the features the floor needs
//     (lifecycle.IsolationFloorFeatures: guarded-writes) before it sets the
//     floor, and sets the floor before it serves.
//   - In FIPS 140-3 mode the floor is forced to strict; a FIPS node that
//     cannot confirm it within lifecycle.IsolationFloorWait refuses to start
//     and serves nothing.
//   - Outside FIPS mode the configured tenant.isolation_policy is applied at
//     the same point.
//
// FIPS daemons run under GODEBUG=fips140=only (setGODEBUG, as
// join_p256_cli_test.go does); the test process, the CLI and the HTTPS
// helpers are not under test for FIPS, so the GODEBUG is set only around a
// daemon's spawn. The floor is observed as the tenant isolation tests observe
// it: under a strict floor the system admin's read of another tenant's user
// is refused for the strict isolation policy; there is no floor read verb.

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

const (
	// floorAppliedMarker is the floor step's success line
	// (lifecycle.setIsolationFloor), logged by a node that wrote the floor
	// or found it written by a node that won the race.
	floorAppliedMarker = "cluster isolation-policy floor applied"
	// nodeServingMarker is logged once the node serves its clients.
	nodeServingMarker = "qrdbd node started, waiting for signals"
	// floorUnconfirmedMarker is the start refusal of a FIPS node
	// (lifecycle.IsolationFloorUnconfirmedError).
	floorUnconfirmedMarker = "not confirmed"
	// floorPassphrase opens every node's barrier.
	floorPassphrase = "fips-floor-order-passphrase"
)

// floorActivationMarkers are the feature gate's lines for a feature that is
// active on this node: activated here, or an activation another node wrote.
var floorActivationMarkers = []string{
	"feature gate: feature activated cluster-wide",
	"feature gate: feature activation observed",
}

// underFIPS runs spawn with GODEBUG=fips140=only when fips is set, so the
// daemon it starts runs in FIPS 140-3 mode, and restores GODEBUG after.
func underFIPS(t *testing.T, fips bool, spawn func()) {
	t.Helper()
	if fips {
		restore := setGODEBUG(t, "fips140=only")
		defer restore()
	}
	spawn()
}

// floorCluster is a static Raft cluster of real qrdbd processes on a
// passphrase barrier, each node's output captured.
type floorCluster struct {
	bin        string
	ca         *testCA
	cfgPath    string
	fips       bool
	raftPorts  []int
	adminPorts []int
	grpcPorts  []int
	dataDirs   []string
	nodeTLS    [][]string
	memberIDs  string
	logs       []*nodeLog
}

func newFloorCluster(t *testing.T, n int, fips bool, extraYAML string) *floorCluster {
	t.Helper()
	c := &floorCluster{
		bin:        buildBinary(t),
		ca:         generateTestCA(t),
		cfgPath:    writeFloorConfig(t, extraYAML),
		fips:       fips,
		raftPorts:  allocatePorts(t, n),
		adminPorts: allocateTCPPorts(t, n),
		grpcPorts:  allocateTCPPorts(t, n),
		dataDirs:   make([]string, n),
		logs:       make([]*nodeLog, n),
	}
	c.nodeTLS, c.memberIDs = c.ca.clusterNodeTLS(t, n)
	for i := range n {
		c.dataDirs[i] = t.TempDir()
	}
	return c
}

func writeFloorConfig(t *testing.T, extraYAML string) string {
	t.Helper()
	cfgPath := t.TempDir() + "/qrdbd.yaml"
	yaml := "seal:\n  enabled: true\n  strategy: passphrase\n" + extraYAML
	if err := os.WriteFile(cfgPath, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return cfgPath
}

// launch spawns node i.
func (c *floorCluster) launch(t *testing.T, i int, run string) {
	t.Helper()
	args := []string{
		"start",
		"--config", c.cfgPath,
		"--listen", fmt.Sprintf("0.0.0.0:%d", c.raftPorts[i]),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", c.raftPorts[i]),
		"--data-dir", c.dataDirs[i],
		"--sm", "pebble",
		"--discovery", "static",
		"--peers", buildPeersFlag(c.raftPorts),
		"--member-identities", c.memberIDs,
		"--shard-id", "1",
		"--replica-id", fmt.Sprintf("%d", i+1),
		"--admin-port", fmt.Sprintf("%d", c.adminPorts[i]),
		"--grpc-port", fmt.Sprintf("%d", c.grpcPorts[i]),
	}
	args = append(args, c.nodeTLS[i]...)
	log := &nodeLog{}
	underFIPS(t, c.fips, func() {
		log.cmd = startNode(t, c.bin, args, fmt.Sprintf("[node%d-%s] ", i+1, run), log)
	})
	c.logs[i] = log
}

// open drives node i's sealed window: the ceremony on the first run, an
// unseal on a restart.
func (c *floorCluster) open(t *testing.T, i int, initialize bool) {
	t.Helper()
	waitForBarrierStatusReachable(t, c.ca, c.adminPorts[i], 90*time.Second)
	if initialize {
		initAndUnsealBarrier(t, c.ca, c.adminPorts[i], floorPassphrase)
		return
	}
	body, status := iraftAPIPost(t, mtlsHTTPClient(t, c.ca, 10*time.Second),
		fmt.Sprintf("https://127.0.0.1:%d/v1/barrier/unseal", c.adminPorts[i]),
		map[string]interface{}{"secret": []byte(floorPassphrase)})
	if status != http.StatusNoContent {
		t.Errorf("unseal node %d: status %d, body: %s", i+1, status, body)
	}
}

// start launches and opens the named nodes together (a Raft cluster needs
// its quorum up to finish opening).
func (c *floorCluster) start(t *testing.T, run string, nodes []int, initialize bool) {
	t.Helper()
	for _, i := range nodes {
		c.launch(t, i, run)
	}
	var wg sync.WaitGroup
	for _, i := range nodes {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c.open(t, idx, initialize)
		}(i)
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
}

// awaitServing waits for each named node to serve.
func (c *floorCluster) awaitServing(t *testing.T, run string, nodes []int) {
	t.Helper()
	for _, i := range nodes {
		waitForHealthy(t, c.dataDirs[i], 90*time.Second)
		waitForAdmin(t, c.ca.Pool, c.adminPorts[i], 90*time.Second)
		if !pollUntil(60*time.Second, 200*time.Millisecond, func() bool {
			return c.logs[i].Contains(nodeServingMarker)
		}) {
			t.Fatalf("%s: node %d serves its admin API but never logged %q", run, i+1, nodeServingMarker)
		}
	}
}

// stopAll stops every running node with SIGTERM and waits for each.
func (c *floorCluster) stopAll(t *testing.T) {
	t.Helper()
	var wg sync.WaitGroup
	for i, l := range c.logs {
		if l == nil {
			continue
		}
		wg.Add(1)
		go func(idx int, l *nodeLog) {
			defer wg.Done()
			if err := l.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Logf("signal node %d: %v", idx+1, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := spawnedDaemon(t, l.cmd).WaitContext(ctx); err != nil && ctx.Err() != nil {
				t.Errorf("node %d: no graceful shutdown: %v", idx+1, err)
			}
		}(i, l)
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
}

// markerIndex is the offset of the first line holding any of markers in
// log, or -1.
func markerIndex(log string, markers ...string) int {
	first := -1
	for _, m := range markers {
		if i := strings.Index(log, m); i >= 0 && (first < 0 || i < first) {
			first = i
		}
	}
	return first
}

// assertFloorStep checks one node's log for the start order: when the node
// ran the floor write, the write set want, after the node saw the floor's
// features active (gated nodes only) and before it served. It reports
// whether the node logged the write.
func assertFloorStep(t *testing.T, who string, log *nodeLog, want string, gated bool) bool {
	t.Helper()
	out := log.String()
	floor := markerIndex(out, floorAppliedMarker)
	serving := markerIndex(out, nodeServingMarker)
	if serving < 0 {
		t.Fatalf("%s: never served", who)
	}
	if floor < 0 {
		return false
	}
	for _, line := range log.Lines(floorAppliedMarker) {
		if !strings.Contains(line, "isolation_policy="+want) {
			t.Fatalf("%s: floor step wrote other than %q: %s", who, want, line)
		}
	}
	if floor > serving {
		t.Fatalf("%s: served before the floor step", who)
	}
	if gated {
		active := markerIndex(out, floorActivationMarkers...)
		if active < 0 || active > floor {
			t.Fatalf("%s: set the floor before %v was active on it", who, lifecycle.IsolationFloorFeatures())
		}
	}
	return true
}

// createFloorProbeTenant creates a prefix tenant through port and returns
// its id: the target of the floor observation.
func createFloorProbeTenant(t *testing.T, client *http.Client, port int, tenantID string) {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR(tenantID + "-admin")
	if err != nil {
		t.Fatalf("certtest.NewCSR: %v", err)
	}
	body, status := postRetryingRetryable(t, tenantCreateClient(client),
		fmt.Sprintf("https://127.0.0.1:%d/v1/tenants", port), tenantCreateWindow,
		map[string]interface{}{
			"id":             tenantID,
			"name":           "Floor Probe",
			"isolation_type": "prefix",
			"admin_username": tenantID + "-admin",
			"admin_csr_pem":  string(csrPEM),
		})
	if status != http.StatusCreated && status != http.StatusOK {
		t.Fatalf("create tenant %s: status %d, body: %s", tenantID, status, body)
	}
}

// assertFloorStrictThrough proves the cluster floor reads strict on the node
// at port: the system admin's read of tenantID's admin is refused for the
// strict isolation policy, and leaks nothing.
func assertFloorStrictThrough(t *testing.T, who string, client *http.Client, port int, tenantID string) {
	t.Helper()
	url := fmt.Sprintf("https://127.0.0.1:%d/users/by-username/%s-admin?tenantID=%s", port, tenantID, tenantID)
	var body []byte
	var status int
	pollUntil(30*time.Second, 250*time.Millisecond, func() bool {
		body, status = iraftAPIGet(t, client, url)
		return status == http.StatusForbidden
	})
	if status != http.StatusForbidden || !strings.Contains(string(body), "isolation policy is strict") {
		t.Fatalf("%s: system admin read of tenant %s: status %d, want 403 for the strict floor; body: %s", who, tenantID, status, body)
	}
	if strings.Contains(string(body), tenantID+".example.com") {
		t.Fatalf("%s: refused read leaked the tenant's records: %s", who, body)
	}
}

// startFloorStandalone starts a standalone qrdbd with captured output,
// opens its barrier and waits for it to serve; it returns the node's REST
// port, a system admin client and the log.
func startFloorStandalone(t *testing.T, fips bool, extraYAML string) (int, *http.Client, *nodeLog) {
	t.Helper()
	bin := buildBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()
	cfgPath := writeStandaloneModeConfig(t, "pebble", extraYAML)
	ports := allocateTCPPorts(t, 2)
	args := []string{
		"start",
		"--config", cfgPath,
		"--mode", "standalone",
		"--data-dir", dataDir,
		"--admin-port", fmt.Sprintf("%d", ports[0]),
		"--grpc-port", fmt.Sprintf("%d", ports[1]),
		"--auth-enabled",
		"--enable-rest",
	}
	args = append(args, ca.tlsFlags(t)...)
	log := &nodeLog{}
	underFIPS(t, fips, func() {
		log.cmd = startNode(t, bin, args, "[standalone] ", log)
	})
	waitForBarrierStatusReachable(t, ca, ports[0], 90*time.Second)
	certPath, keyPath := initAndUnsealBarrier(t, ca, ports[0], floorPassphrase)
	waitForAdmin(t, ca.Pool, ports[0], 90*time.Second)
	if !pollUntil(60*time.Second, 200*time.Millisecond, func() bool { return log.Contains(nodeServingMarker) }) {
		t.Fatalf("standalone node serves its admin API but never logged %q", nodeServingMarker)
	}
	return ports[0], mtlsHTTPClientFromFiles(t, ca, certPath, keyPath, 30*time.Second), log
}

// TestStandalone_FIPSFloorStrictBeforeServe: a standalone FIPS node writes
// the strict floor before it serves (no gate: no wait), and the floor holds.
func TestStandalone_FIPSFloorStrictBeforeServe(t *testing.T) {
	port, client, log := startFloorStandalone(t, true, "")
	if !assertFloorStep(t, "standalone", log, "strict", false) {
		t.Fatal("standalone FIPS node served without writing the strict floor")
	}
	tenantID := fmt.Sprintf("fips-sa-%d", time.Now().UnixNano())
	createFloorProbeTenant(t, client, port, tenantID)
	assertFloorStrictThrough(t, "standalone", client, port, tenantID)
}

// TestStandalone_NonFIPS_ConfiguredFloor: outside FIPS the configured floor
// is applied at the same point, before the node serves.
func TestStandalone_NonFIPS_ConfiguredFloor(t *testing.T) {
	port, client, log := startFloorStandalone(t, false, "tenant:\n  isolation_policy: strict\n")
	if !assertFloorStep(t, "standalone", log, "strict", false) {
		t.Fatal("standalone node served without applying tenant.isolation_policy")
	}
	tenantID := fmt.Sprintf("cfg-sa-%d", time.Now().UnixNano())
	createFloorProbeTenant(t, client, port, tenantID)
	assertFloorStrictThrough(t, "standalone", client, port, tenantID)
}

// runFloorCluster starts every node of a new cluster, checks each node's
// floor step after activation and before serving, and observes the strict
// floor through every node.
func runFloorCluster(t *testing.T, c *floorCluster) {
	t.Helper()
	all := make([]int, len(c.raftPorts))
	for i := range all {
		all[i] = i
	}
	c.start(t, "R1", all, true)
	c.awaitServing(t, "R1", all)
	wrote := 0
	for i, l := range c.logs {
		// A one-node cluster holds only this binary and runs no gate (see
		// docs/clustering/architecture.md, "One binary, no gate").
		if assertFloorStep(t, fmt.Sprintf("node %d", i+1), l, "strict", len(c.logs) > 1) {
			wrote++
		}
	}
	if wrote == 0 {
		t.Fatal("no node logged the floor write")
	}
	client := mtlsHTTPClient(t, c.ca, 30*time.Second)
	leaderPort := waitForLeaderViaAdmin(t, c.ca, c.adminPorts, 60*time.Second)
	tenantID := fmt.Sprintf("floor-%d", time.Now().UnixNano())
	createFloorProbeTenant(t, client, leaderPort, tenantID)
	for i, port := range c.adminPorts {
		assertFloorStrictThrough(t, fmt.Sprintf("node %d", i+1), client, port, tenantID)
	}
}

// TestCluster_FIPSSingleFounder_FloorStrict: a one-node FIPS Raft cluster
// activates its features at once, sets the strict floor, serves, and creates
// a tenant under it.
func TestCluster_FIPSSingleFounder_FloorStrict(t *testing.T) {
	runFloorCluster(t, newFloorCluster(t, 1, true, ""))
}

// TestCluster_FIPSThreeFounders_FloorStrictAfterActivation: three FIPS
// founders set the strict floor only after the floor's features are active,
// and before serving.
func TestCluster_FIPSThreeFounders_FloorStrictAfterActivation(t *testing.T) {
	runFloorCluster(t, newFloorCluster(t, 3, true, ""))
}

// TestCluster_NonFIPS_ConfiguredFloorAfterActivation: the configured
// tenant.isolation_policy is applied in the same order outside FIPS.
func TestCluster_NonFIPS_ConfiguredFloorAfterActivation(t *testing.T) {
	runFloorCluster(t, newFloorCluster(t, 3, false, "tenant:\n  isolation_policy: strict\n"))
}

// TestCluster_FIPSFounderAbsent_NodeRefusesToServe: two of three FIPS
// founders start. Every member must advertise before a feature activates, so
// the floor cannot be confirmed: each node exits non-zero within the bound
// plus the leader wait, names the inactive feature, and never serves.
func TestCluster_FIPSFounderAbsent_NodeRefusesToServe(t *testing.T) {
	c := newFloorCluster(t, 3, true, "")
	started := []int{0, 1}
	c.start(t, "R1", started, true)

	// The sealed-window listener holds the REST and gRPC sockets from
	// before the ceremony, so a socket check cannot tell serving apart; the
	// node serves its clients only once it logs nodeServingMarker.
	bound := lifecycle.IsolationFloorWait + 120*time.Second
	for _, i := range started {
		ctx, cancel := context.WithTimeout(context.Background(), bound)
		err := spawnedDaemon(t, c.logs[i].cmd).WaitContext(ctx)
		timedOut := ctx.Err() != nil
		cancel()
		if timedOut {
			t.Fatalf("node %d still running %v after its start; a FIPS node without the floor must refuse", i+1, bound)
		}
		if err == nil {
			t.Fatalf("node %d exited zero; want a non-zero exit for the unconfirmed floor", i+1)
		}
	}

	for _, i := range started {
		out := c.logs[i].String()
		if !strings.Contains(out, floorUnconfirmedMarker) {
			t.Fatalf("node %d: exit does not report the unconfirmed floor", i+1)
		}
		inactive := inactiveFeatureList(out)
		for _, f := range lifecycle.IsolationFloorFeatures() {
			if !slices.Contains(inactive, string(f)) {
				t.Fatalf("node %d: refusal does not name the inactive feature %s", i+1, f)
			}
		}
		if strings.Contains(out, nodeServingMarker) || strings.Contains(out, floorAppliedMarker) {
			t.Fatalf("node %d set the floor or served before refusing", i+1)
		}
	}
}

// inactiveFeatureList is the feature names of the first "features not
// activated: a, b" refusal in out, or nil when out holds none.
func inactiveFeatureList(out string) []string {
	const marker = "features not activated: "
	i := strings.Index(out, marker)
	if i < 0 {
		return nil
	}
	list, _, _ := strings.Cut(out[i+len(marker):], "\n")
	var names []string
	for _, name := range strings.Split(list, ", ") {
		// The refusal may be wrapped: a name ends at its first separator.
		if end := strings.IndexAny(name, " ;:)\"\t"); end >= 0 {
			name = name[:end]
		}
		names = append(names, name)
	}
	return names
}

// TestCluster_FIPSRestart_FloorAlreadyStrict: once the floor is strict and
// the features are activated, a FIPS cluster restarted with one member down
// starts: the stored floor already holds, so the nodes do not wait.
func TestCluster_FIPSRestart_FloorAlreadyStrict(t *testing.T) {
	c := newFloorCluster(t, 3, true, "")
	runFloorCluster(t, c)
	c.stopAll(t)

	up := []int{0, 1}
	c.start(t, "R2", up, false)
	c.awaitServing(t, "R2", up)
	for _, i := range up {
		if strings.Contains(c.logs[i].String(), floorUnconfirmedMarker) {
			t.Fatalf("R2: node %d reported the floor unconfirmed", i+1)
		}
	}
	client := mtlsHTTPClient(t, c.ca, 30*time.Second)
	leaderPort := waitForLeaderViaAdmin(t, c.ca, []int{c.adminPorts[0], c.adminPorts[1]}, 60*time.Second)
	tenantID := fmt.Sprintf("restart-%d", time.Now().UnixNano())
	createFloorProbeTenant(t, client, leaderPort, tenantID)
	for _, i := range up {
		assertFloorStrictThrough(t, fmt.Sprintf("R2 node %d", i+1), client, c.adminPorts[i], tenantID)
	}
}
