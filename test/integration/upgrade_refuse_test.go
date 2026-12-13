//go:build integration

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

package integration_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestUpgrade_OldBinaryRefusesActivatedDataDir_CLI (T4; rolling-upgrades
// clause 4): a cluster started on N rolls every node to N+1 and activates
// the probe, and the probe's put on every transport replicates as
// OpUpgradeProbe to every member. The N binary then refuses to start on an
// N+1 node's data directory with featuregate.UnsupportedFeatureError while
// the two surviving N+1 members keep serving writes on every transport; the
// node starts again on N+1 and every key reads back on every member.
//
// The test also checks the two durability properties of the refusal. Probe
// puts are committed while node 2 is down, so the N binary's replica is
// handed OpUpgradeProbe entries it has no handler for. The N binary's log
// shows its startup order: the shard's replica starts and catches up from
// the leader, then the feature gate reads the activated set and refuses.
// The assertions prove:
//   - from the N binary's log, that its state machine applied nothing it
//     cannot decode during that catch-up: no OpUpgradeProbe apply and no
//     absent-capability or unknown-opcode refusal of an entry;
//   - from `admin state-hash` on every member after node 2 rejoins on N+1,
//     that every shard's replicas agree (same hash and record count) at
//     one applied index, with node 2 at or past the index it stopped at,
//     and that node 2's N+1 log shows it applied the pending probes itself.
func TestUpgrade_OldBinaryRefusesActivatedDataDir_CLI(t *testing.T) {
	bins := buildUpgradeBinaries(t)
	c := startUpgradeCluster(t, []string{bins.n, bins.n, bins.n})
	for i := range c.nodes {
		c.roll(t, i, bins.next)
	}
	awaitActivated(t, c.logs, upgradeProbeFeature)

	want := make(map[string]string, 4*len(multiProtocols))
	probeKeys := make([]string, 0, len(multiProtocols))
	for _, proto := range multiProtocols {
		key := fmt.Sprintf("%sactivated/%s", upgradeProbeKeyPrefix, proto.name)
		value := "activated-" + proto.name
		putAcked(t, c.nodes[0], proto, key, value)
		want[key] = value
		probeKeys = append(probeKeys, key)
	}
	c.requireReadsEverywhere(t, want)
	awaitProbeApplied(t, c, probeKeys)

	const node = 1
	// Every member agrees on every shard before node 2 stops; node 2's
	// applied index there is the floor its rejoin must reach again.
	before := awaitStateHashAgreement(t, c, nil, "before node 2 stops")
	floor := make(map[replicaKey]uint64, len(before))
	for key, set := range before {
		floor[key] = set[node].AppliedIndex
	}

	stopNode(t, c.cmds[node], 10*time.Second)

	// Probe puts committed while node 2 is down are OpUpgradeProbe entries
	// in node 2's log past its applied index: the N binary's replica is
	// handed them as soon as it rejoins.
	pending := make([]string, 0, len(multiProtocols))
	for _, proto := range multiProtocols {
		key := fmt.Sprintf("%spending/%s", upgradeProbeKeyPrefix, proto.name)
		value := "pending-" + proto.name
		putAcked(t, c.nodes[0], proto, key, value)
		want[key] = value
		pending = append(pending, key)
	}
	awaitProbeAppliedOn(t, c, []int{0, 2}, pending)

	oldLog := &nodeLog{}
	c.cmds[node] = startNode(t, bins.n, c.args[node], fmt.Sprintf("[node%d-N] ", node+1), oldLog)
	if err := awaitNodeExit(t, c.cmds[node], 2*time.Minute); err == nil {
		t.Fatalf("the N binary exited cleanly on node %d after %s activated, want a refusal", node+1, upgradeProbeFeature)
	}
	// upgradeProbeFeature is featuregate.UpgradeProbe by value; the N
	// binary names it from the activated set it read.
	refusal := (&featuregate.UnsupportedFeatureError{Feature: upgradeProbeFeature}).Error()
	if !strings.Contains(oldLog.String(), refusal) {
		t.Fatalf("the N binary's log on node %d does not hold the refusal %q", node+1, refusal)
	}
	// The N binary applied nothing it cannot decode: no OpUpgradeProbe
	// apply, and no refusal of the opcode by its state machine. These
	// report and go on, so a failing run also shows the rejoin below.
	if applied := probeAppliedKeys(oldLog.String()); len(applied) != 0 {
		t.Errorf("the N binary on node %d applied %v as OpUpgradeProbe", node+1, applied)
	}
	var undecodable []string
	for _, refused := range []string{
		"statemachine: absent capability",
		(&protocol.UnknownOpError{Op: upgradeProbeOp}).Error(),
		fmt.Sprintf("invalid opcode: 0x%02x", upgradeProbeOp),
		fmt.Sprintf("unknown opcode: 0x%02X", upgradeProbeOp),
		fmt.Sprintf("statemachine: unknown opcode: %d", upgradeProbeOp),
	} {
		for _, line := range oldLog.Lines(refused) {
			if line = strings.TrimSpace(line); !slices.Contains(undecodable, line) {
				undecodable = append(undecodable, line)
			}
		}
	}
	if len(undecodable) != 0 {
		t.Errorf("the N binary on node %d applied entries it cannot decode:\n%s", node+1, strings.Join(undecodable, "\n"))
	}

	// The surviving N+1 members keep a quorum and serve every transport
	// while the N binary is refused.
	for _, i := range []int{0, 2} {
		for _, proto := range multiProtocols {
			key := fmt.Sprintf("refused/node%d/%s", i+1, proto.name)
			value := fmt.Sprintf("survivor-node%d-%s", i+1, proto.name)
			putAcked(t, c.nodes[i], proto, key, value)
			want[key] = value
		}
	}

	rejoinFrom := len(c.logs[node].String())
	c.roll(t, node, bins.next)

	// Node 2 rejoins on N+1 at or past the index it stopped at, and every
	// member holds the same state at one applied index per shard: the
	// entries the N binary was handed were left for N+1 to apply. The
	// digests come before the reads so a divergence is reported by index.
	after := awaitStateHashAgreement(t, c, floor, "after node 2 rejoins on N+1")
	c.requireReadsEverywhere(t, want)
	for key, at := range floor {
		if got := after[key][node].AppliedIndex; got < at {
			t.Fatalf("node 2 rejoined %+v at applied index %d, before the %d it stopped at", key, got, at)
		}
	}
	var missing []string
	if !pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
		applied := probeAppliedKeys(c.logs[node].String()[rejoinFrom:])
		missing = missing[:0]
		for _, key := range pending {
			if !slices.ContainsFunc(applied, func(a string) bool { return probeKeyMatches(a, key) }) {
				missing = append(missing, key)
			}
		}
		return len(missing) == 0
	}) {
		t.Fatalf("node 2 on N+1 never applied %v, the probes committed while it was down", missing)
	}
}
