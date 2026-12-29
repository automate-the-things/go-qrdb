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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The messages of the two withdrawal refusals (featuregate's
// UnknownFeatureError and WithdrawActivatedError), which every transport
// carries to the CLI beside the structured reason.
const (
	withdrawUnknownText   = "is not gated by this binary"
	withdrawActivatedText = "cannot be withdrawn"
)

// withdrawFeatureCLI runs `qrdb cluster features withdraw f --output json`
// against node over proto.
func withdrawFeatureCLI(t *testing.T, node *multiProtoNode, proto multiProtocol, f string) (string, error) {
	t.Helper()
	return runCLIProto(t, node, proto, "--output", "json", "cluster", "features", "withdraw", "--assume-yes", f)
}

// requireWithdrawn withdraws f through node over every transport and asserts
// each answer is f's withdrawn decision record naming every replica in by.
func requireWithdrawn(t *testing.T, node *multiProtoNode, f string, by ...uint64) {
	t.Helper()
	for _, proto := range multiProtocols {
		out, err := withdrawFeatureCLI(t, node, proto, f)
		if err != nil {
			t.Fatalf("[%s] cluster features withdraw %s: %v\noutput: %s", proto.name, f, err, out)
		}
		var rec transport.FeatureWithdrawal
		if err := json.Unmarshal([]byte(out), &rec); err != nil {
			t.Fatalf("[%s] cluster features withdraw %s: output is not a decision record: %v\n%s", proto.name, f, err, out)
		}
		if rec.Feature != f || rec.Decision != "withdrawn" {
			t.Fatalf("[%s] decision record = %+v, want %s withdrawn", proto.name, rec, f)
		}
		for _, id := range by {
			if !slices.Contains(rec.WithdrawnBy, id) {
				t.Fatalf("[%s] withdrawn_by = %v, want it to name replica %d", proto.name, rec.WithdrawnBy, id)
			}
		}
	}
}

// requireWithdrawRefused asserts a withdrawal of f through node is refused
// with text on every transport.
func requireWithdrawRefused(t *testing.T, node *multiProtoNode, f, text string) {
	t.Helper()
	for _, proto := range multiProtocols {
		out, err := withdrawFeatureCLI(t, node, proto, f)
		if err == nil {
			t.Fatalf("[%s] cluster features withdraw %s succeeded, want it refused (%q)\noutput: %s", proto.name, f, text, out)
		}
		if !strings.Contains(out, text) {
			t.Fatalf("[%s] cluster features withdraw %s refused with %q, want %q", proto.name, f, out, text)
		}
	}
}

// TestFeatureWithdraw_MixedCluster_CLI (go-qrdb#2124): in a mixed cluster,
// two N members and one N+1, the operator withdraws the N+1 feature the
// round waits on. An N member refuses the withdrawal on every transport --
// its binary does not gate the feature -- and so does any member for a
// feature no binary gates. The N+1 member withdraws it on every transport,
// answering the withdrawn decision record that names its replica; a repeat
// changes nothing. After every member is rolled to N+1, the feature never
// activates: no member logs the activation, a gated put is not proposed as
// the new command, and a now-N+1 member's own withdrawal joins the record.
func TestFeatureWithdraw_MixedCluster_CLI(t *testing.T) {
	bins := buildUpgradeBinaries(t)
	c := startUpgradeCluster(t, []string{bins.n, bins.n, bins.next})
	probe := string(upgradeProbeFeature)

	requireWithdrawRefused(t, c.nodes[0], probe, withdrawUnknownText)
	requireWithdrawRefused(t, c.nodes[2], "no-such-feature", withdrawUnknownText)

	requireWithdrawn(t, c.nodes[2], probe, 3)

	c.roll(t, 0, bins.next)
	c.roll(t, 1, bins.next)

	want := make(map[string]string, 3*len(multiProtocols))
	for i, node := range c.nodes {
		for _, proto := range multiProtocols {
			key := fmt.Sprintf("%swithdrawn/node%d-%s", upgradeProbeKeyPrefix, i+1, proto.name)
			value := "withdrawn-" + proto.name
			putAcked(t, node, proto, key, value)
			want[key] = value
		}
	}
	c.requireReadsEverywhere(t, want)
	// Every member runs N+1, so an activation not held back by the
	// withdrawal would follow within the gate's round; watch long enough
	// for it to show.
	if pollUntil(30*time.Second, 500*time.Millisecond, func() bool {
		return len(activatedOn(c.logs, upgradeProbeFeature)) != 0
	}) {
		t.Fatalf("%s activated on nodes %v after it was withdrawn", upgradeProbeFeature, activatedOn(c.logs, upgradeProbeFeature))
	}
	requireNoProbeApplied(t, c, "after the feature was withdrawn")

	requireWithdrawn(t, c.nodes[0], probe, 3, 1)
}

// TestFeatureWithdraw_Activated_CLI (go-qrdb#2124): once every member runs
// N+1 and the feature's activation commits, the activation is permanent:
// a withdrawal through any member is refused on every transport.
func TestFeatureWithdraw_Activated_CLI(t *testing.T) {
	bins := buildUpgradeBinaries(t)
	c := startUpgradeCluster(t, []string{bins.next, bins.next, bins.next})
	awaitActivated(t, c.logs, upgradeProbeFeature)

	for _, node := range c.nodes {
		requireWithdrawRefused(t, node, string(upgradeProbeFeature), withdrawActivatedText)
	}
}
