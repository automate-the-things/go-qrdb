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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// manifestLeanTag is the build tag the lean daemon is built without.
const manifestLeanTag = "qrdb_ts"

// manifestLeanTags is qrdbdharness.DefaultBuildTags without manifestLeanTag.
// It is spelled out because the integration image builds the same set
// (TestIntegrationImageWarmsEveryHarnessBuild reads it from here).
const manifestLeanTags = "codec_json raft qrdb_vector qrdb_vlog qrdb_sql qrdb_mysql qrdb_pgsql"

// releasedLeanModuleDir is the module that pins the release whose lean qrdbd
// starts the data directory TestDataManifest_ReleasedLeanDirectoryRefused
// opens with this tree's lean build. Its go.mod names the release and says why it is that one.
const releasedLeanModuleDir = "testdata/released-lean"

// buildReleasedLeanBinary builds the qrdbd of the release
// releasedLeanModuleDir pins, without manifestLeanTag, from that release's own
// source as the module proxy serves it, so the test needs neither the tag nor
// the commit in the clone. A build that cannot be made fails the test.
func buildReleasedLeanBinary(t *testing.T) string {
	t.Helper()
	version := pinnedRelease(t, releasedLeanModuleDir)
	root, err := filepath.Abs(releasedLeanModuleDir)
	if err != nil {
		t.Fatalf("resolve %s: %v", releasedLeanModuleDir, err)
	}
	bin, err := qrdbdharness.BuildBinary(releasedDaemonPackage,
		qrdbdharness.WithRepoRoot(root),
		qrdbdharness.WithBuildTags(manifestLeanTags),
		qrdbdharness.WithBinaryName("qrdbd-released-lean"),
		qrdbdharness.WithReleaseVersion(strings.TrimPrefix(version, "v")))
	if err != nil {
		t.Fatalf("cannot obtain the lean qrdbd %s, the release test/integration/%s/go.mod pins: %v\n"+
			"Its modules come from the module cache or GOPROXY; where GOPROXY is off, run `go mod download` in that directory first.",
			version, releasedLeanModuleDir, err)
	}
	return bin
}

// buildManifestBinary builds qrdbd stamped release, without manifestLeanTag
// when lean is set.
func buildManifestBinary(t *testing.T, name, release string, lean bool) string {
	t.Helper()
	var bin string
	var err error
	if lean {
		want := slices.DeleteFunc(strings.Fields(qrdbdharness.DefaultBuildTags),
			func(tag string) bool { return tag == manifestLeanTag })
		if got := strings.Fields(manifestLeanTags); !slices.Equal(got, want) {
			t.Fatalf("manifestLeanTags = %q, want the default tags without %s: %q", got, manifestLeanTag, want)
		}
		bin, err = qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage,
			qrdbdharness.WithBuildTags(manifestLeanTags),
			qrdbdharness.WithBinaryName(name),
			qrdbdharness.WithReleaseVersion(release))
	} else {
		bin, err = qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage,
			qrdbdharness.WithBinaryName(name),
			qrdbdharness.WithReleaseVersion(release))
	}
	if err != nil {
		t.Fatalf("build %s: %v", name, err)
	}
	return bin
}

// manifestNode is one raft-free daemon whose binary a test changes between
// starts on the same data directory and arguments.
type manifestNode struct {
	*multiProtoNode
}

// manifestProto is the transport these tests reach a node over: REST.
var manifestProto = multiProtocol{name: "rest", scheme: "https"}

// startManifestNode starts bin with --mode standalone on a new data directory
// and returns once the CLI is served.
func startManifestNode(t *testing.T, bin string) *manifestNode {
	t.Helper()
	ports := allocateTCPPorts(t, 2)
	n := &manifestNode{
		multiProtoNode: &multiProtoNode{
			cli:      buildCLIBinary(t),
			ca:       generateTestCA(t),
			dataDir:  t.TempDir(),
			restPort: ports[0],
			grpcPort: ports[1],
		},
	}
	n.startArgs = append([]string{
		"start",
		"--config", writeNoneSealConfig(t),
		"--mode", "standalone",
		"--data-dir", n.dataDir,
		"--admin-port", fmt.Sprintf("%d", n.restPort),
		"--grpc-port", fmt.Sprintf("%d", n.grpcPort),
	}, n.ca.tlsFlags(t)...)

	n.proc = startNode(t, bin, n.startArgs, "[first] ")
	waitForBarrierStatusReachable(t, n.ca, n.restPort, 90*time.Second)
	initAndUnsealBarrier(t, n.ca, n.restPort, "")
	waitForAdmin(t, n.ca.Pool, n.restPort, 90*time.Second)
	n.clientCert, n.clientKey = n.ca.boundAdminCert(t, n.dataDir)
	waitForCLIProtoReady(t, n.multiProtoNode, manifestProto, 60*time.Second)
	return n
}

// startOn starts the stopped node again on bin and returns once the CLI is
// served.
func (n *manifestNode) startOn(t *testing.T, bin string) {
	t.Helper()
	n.proc = startNode(t, bin, n.startArgs, "[again] ")
	waitForNodesSelfUnsealed(t, n.ca, n.restPort)
	waitForAdmin(t, n.ca.Pool, n.restPort, 90*time.Second)
	waitForCLIProtoReady(t, n.multiProtoNode, manifestProto, 60*time.Second)
}

// run runs one CLI command against the node and returns its output.
func (n *manifestNode) run(t *testing.T, args ...string) string {
	t.Helper()
	return runManifestCLI(t, n.multiProtoNode, args...)
}

// runManifestCLI runs one CLI command against node and returns its output.
func runManifestCLI(t *testing.T, node *multiProtoNode, args ...string) string {
	t.Helper()
	out, err := runCLIProto(t, node, manifestProto, args...)
	if err != nil {
		t.Fatalf("qrdb %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

// writeManifestPoint writes the one point of metric through node.
func writeManifestPoint(t *testing.T, node *multiProtoNode, metric string) {
	t.Helper()
	runManifestCLI(t, node, "ts", "write", "--metric", metric, "--value", "42")
}

// requireManifestPoint requires node to serve the point writeManifestPoint
// wrote, and no other.
func requireManifestPoint(t *testing.T, node *multiProtoNode, metric string) {
	t.Helper()
	out := runManifestCLI(t, node, "--output", "json", "ts", "query", "--metric", metric,
		"--start", "0", "--end", strconv.FormatInt(time.Now().UnixNano(), 10))
	var resp tsQueryResponseJSON
	if err := json.Unmarshal([]byte(out), &resp); err != nil {
		t.Fatalf("ts query output %q: %v", out, err)
	}
	if len(resp.Points) != 1 || resp.Points[0].Value != 42 {
		t.Fatalf("ts query after the refused start = %+v, want the one point written before it", resp.Points)
	}
}

// ledgerDataFeatures returns the data features dataDir's activation ledger
// records.
func ledgerDataFeatures(t *testing.T, dataDir string) []feature.Feature {
	t.Helper()
	recorded, err := featuregate.ReadLedger(dataDir)
	if err != nil {
		t.Fatalf("read the feature ledger: %v", err)
	}
	return slices.DeleteFunc(recorded, func(f feature.Feature) bool { return !featuregate.IsDataFeature(f) })
}

// requireLeanBuildRefused runs the lean daemon with args, requires it to exit
// non-zero, naming the feature it lacks and the tag that builds it, and returns
// what it logged.
func requireLeanBuildRefused(t *testing.T, lean string, args []string) string {
	t.Helper()
	return requireStartRefused(t, lean, args,
		"has activated feature "+string(featuregate.TimeSeriesData)+", which this binary was built without",
		"built with the tag "+manifestLeanTag)
}

// requireStartRefused runs the lean daemon with args, requires it to exit
// non-zero with every one of reasons in its output, and returns what it logged.
func requireStartRefused(t *testing.T, lean string, args []string, reasons ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, lean, args...)
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("lean build still running after 90s, want a refused start; output tail:\n%s", standaloneBackTail(out))
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("lean build: err = %v, want a non-zero exit; output tail:\n%s", err, standaloneBackTail(out))
	}
	for _, want := range reasons {
		if !strings.Contains(string(out), want) {
			t.Fatalf("lean build exited %d without %q; output tail:\n%s", exitErr.ExitCode(), want, standaloneBackTail(out))
		}
	}
	return string(out)
}

// raftHostStartLogs are the lines a member logs as it starts its Raft host:
// the first once the Raft WAL is open, the second once the host exists.
var raftHostStartLogs = []string{"raft WAL configured", "raft member identity"}

// TestDataManifest_StandaloneRefusesLeanBuild proves a raft-free node's data
// directory records timeseries-data with its first time-series write and not
// before, that a build without qrdb_ts then refuses the directory, naming the
// feature, and that the build that has it starts there again and serves the
// data.
func TestDataManifest_StandaloneRefusesLeanBuild(t *testing.T) {
	full := buildManifestBinary(t, "qrdbd-manifest-full", upgradeReleaseN, false)
	lean := buildManifestBinary(t, "qrdbd-manifest-lean", upgradeReleaseN, true)
	const metric = "manifest.standalone"

	n := startManifestNode(t, full)
	if got := ledgerDataFeatures(t, n.dataDir); len(got) != 0 {
		t.Fatalf("data features recorded before any write = %v, want none", got)
	}
	writeManifestPoint(t, n.multiProtoNode, metric)
	if got := ledgerDataFeatures(t, n.dataDir); !slices.Equal(got, []feature.Feature{featuregate.TimeSeriesData}) {
		t.Fatalf("data features recorded after a time-series write = %v, want %s", got, featuregate.TimeSeriesData)
	}
	stopNode(t, n.proc, 10*time.Second)

	requireLeanBuildRefused(t, lean, n.startArgs)

	n.startOn(t, full)
	requireManifestPoint(t, n.multiProtoNode, metric)
}

// TestDataManifest_MemberRefusesLeanBuild proves the same on a member of a
// three-node cluster, whose ledger records timeseries-data when the cluster
// activates it: the data directory of a member that holds time-series data is
// refused by a build without qrdb_ts, and the cluster starts again on the build
// that has it and the member serves the data. The peers are down while the lean
// build starts and it opens no Raft storage, so the refusal comes from the
// member's own ledger and not from what the cluster has activated.
func TestDataManifest_MemberRefusesLeanBuild(t *testing.T) {
	full := buildManifestBinary(t, "qrdbd-manifest-full", upgradeReleaseN, false)
	lean := buildManifestBinary(t, "qrdbd-manifest-lean", upgradeReleaseN, true)
	const (
		member = 2
		metric = "manifest.member"
	)

	c := startUpgradeCluster(t, []string{full, full, full})
	awaitActivated(t, c.logs, featuregate.TimeSeriesData)
	writeManifestPoint(t, c.nodes[member], metric)
	c.stopNode(t, member)
	if got := ledgerDataFeatures(t, c.dataDirs[member]); !slices.Contains(got, featuregate.TimeSeriesData) {
		t.Fatalf("data features the member recorded = %v, want them to hold %s", got, featuregate.TimeSeriesData)
	}

	for i := range c.nodes {
		if i != member {
			c.stopNode(t, i)
		}
	}

	out := requireLeanBuildRefused(t, lean, c.args[member])
	for _, line := range raftHostStartLogs {
		if !c.logs[member].Contains(line) {
			t.Fatalf("the member's start on the full build never logged %q, so its absence proves nothing", line)
		}
		if strings.Contains(out, line) {
			t.Fatalf("lean build logged %q before it refused, want the refusal before the Raft host starts; output tail:\n%s",
				line, standaloneBackTail([]byte(out)))
		}
	}

	c.restartStopped(t, full)
	requireManifestPoint(t, c.nodes[member], metric)
}

// TestDataManifest_LeanDirectoryUpgrades proves a data directory the lean build
// of one release started and wrote, which records no data feature, starts on
// the lean build of the next release with its data. Both are this tree's lean
// build, stamped upgradeReleaseN and upgradeReleaseNext, so both write the
// encrypted-file header this tree writes.
func TestDataManifest_LeanDirectoryUpgrades(t *testing.T) {
	lean := buildManifestBinary(t, "qrdbd-manifest-lean", upgradeReleaseN, true)
	next := buildManifestBinary(t, "qrdbd-manifest-lean-next", upgradeReleaseNext, true)

	n := startManifestNode(t, lean)
	n.run(t, "kv", "put", "manifest-key", "kept")
	stopNode(t, n.proc, 10*time.Second)
	if got := ledgerDataFeatures(t, n.dataDir); len(got) != 0 {
		t.Fatalf("data features a lean node recorded = %v, want none", got)
	}

	n.startOn(t, next)
	if out := n.run(t, "kv", "get", "manifest-key"); !strings.Contains(out, "kept") {
		t.Fatalf("kv get on the next release's lean build = %q, want the value written before the upgrade", out)
	}
}

// TestDataManifest_ReleasedLeanDirectoryRefused proves this tree's lean build
// refuses, with encfs.ErrUnsupportedVersion, a data directory the published
// release releasedLeanModuleDir pins started and wrote, whose encrypted files
// carry an earlier header version, and that the refused start leaves the
// directory as that release can still start on it and read its value.
func TestDataManifest_ReleasedLeanDirectoryRefused(t *testing.T) {
	released := buildReleasedLeanBinary(t)
	lean := buildManifestBinary(t, "qrdbd-manifest-lean", upgradeReleaseN, true)

	n := startManifestNode(t, released)
	n.run(t, "kv", "put", "manifest-key", "kept")
	stopNode(t, n.proc, 10*time.Second)

	requireStartRefused(t, lean, n.startArgs, encfs.ErrUnsupportedVersion.Error())

	n.startOn(t, released)
	if out := n.run(t, "kv", "get", "manifest-key"); !strings.Contains(out, "kept") {
		t.Fatalf("kv get on the published release after the refused start = %q, want the value it wrote", out)
	}
}
