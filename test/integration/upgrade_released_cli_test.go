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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestUpgrade_PendingUserTTLActivatedRefusesV0585_CLI (T4's fixed
// historical pair): a three-node cluster of this tree's qrdbd activates
// pending-user-ttl, and the released v0.58.5-alpha qrdbd, which does not know
// the feature, refuses to start on a member's data directory with
// featuregate.UnsupportedFeatureError. This tree's qrdbd then starts on that
// directory again.
//
// This tree activates other features that release lacks too, and the error
// names only the first of them the release reads, so the test accepts any
// feature every member logs as activated, not pending-user-ttl alone. The
// members still activate features when the node stops, and each logs an
// activation when its own refresh learns of it, which can be after the release
// has refused it: the test waits for the refused feature in every log.
//
// The nodes run with seal.enabled: false. With the seal subsystem on, under
// every strategy including "none", this tree writes Pebble's logs in an
// encrypted-file layout v0.58.5-alpha does not have, and that release exits
// on the first MANIFEST it opens, before it reads the activated set.
func TestUpgrade_PendingUserTTLActivatedRefusesV0585_CLI(t *testing.T) {
	released := buildReleasedBinary(t)
	current := buildBinary(t)

	cfg := filepath.Join(t.TempDir(), "qrdbd.yaml")
	// auth.enabled requires seal.enabled, so the two go off together.
	if err := os.WriteFile(cfg, []byte("seal:\n  enabled: false\nauth:\n  enabled: false\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	const nodes = 3
	ca := generateTestCA(t)
	ports := allocatePorts(t, nodes)
	certs, keys := make([]string, nodes), make([]string, nodes)
	for i, port := range ports {
		certs[i], keys[i] = ca.generateNodeCertWithSPIFFE(t, fmt.Sprintf("127.0.0.1:%d", port), clusterTestTrustDomain)
	}
	members := memberIdentitiesFlag(t, certs)

	args := make([][]string, nodes)
	cmds := make([]*exec.Cmd, nodes)
	logs := make([]*nodeLog, nodes)
	for i, port := range ports {
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		args[i] = []string{
			"start",
			"--config", cfg,
			"--data-dir", t.TempDir(),
			"--sm", "pebble",
			"--discovery", "static",
			"--listen", addr,
			"--raft-address", addr,
			"--peers", buildPeersFlag(ports),
			"--member-identities", members,
			"--shard-id", "1",
			"--replica-id", strconv.Itoa(i + 1),
			"--tls-ca-file", ca.CertPath,
			"--tls-cert-file", certs[i],
			"--tls-key-file", keys[i],
		}
		logs[i] = &nodeLog{}
		cmds[i] = startNode(t, current, args[i], fmt.Sprintf("[node%d] ", i+1), logs[i])
	}
	awaitActivated(t, logs, featuregate.PendingUserTTL)

	const node = 1
	stopNode(t, cmds[node], nodeStopTimeout)

	oldLog := &nodeLog{}
	old := startNode(t, released, args[node], fmt.Sprintf("[node%d-released] ", node+1), oldLog)
	if err := awaitNodeExit(t, old, 2*time.Minute); err == nil {
		t.Fatalf("qrdbd %s exited cleanly after %s activated, want a refusal", releasedVersion(t), featuregate.PendingUserTTL)
	}
	supported := featuregate.Supported()
	refused := slices.IndexFunc(supported, func(f feature.Feature) bool {
		return strings.Contains(oldLog.String(), (&featuregate.UnsupportedFeatureError{Feature: f}).Error())
	})
	if refused < 0 {
		t.Fatalf("the log of qrdbd %s refuses no feature this tree supports", releasedVersion(t))
	}

	again := &nodeLog{}
	startNode(t, current, args[node], fmt.Sprintf("[node%d again] ", node+1), again)
	logs[node] = again
	awaitActivated(t, logs, featuregate.PendingUserTTL)
	awaitActivated(t, logs, supported[refused])
}
