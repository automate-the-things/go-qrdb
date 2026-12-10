//go:build integration

// Copyright (c) 2025 Jeremy Hahn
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

package integration_test

import (
	"strings"
	"testing"
	"time"
)

// TestTenantHome_StandaloneSurvivesKill: row 1729 slice 5. A standalone
// qrdbd serves a barrier tenant's database from the tenant's own home. The
// daemon is killed (SIGKILL, no shutdown) right after the tenant's writes
// are acknowledged; the restarted daemon unseals, auto-unseals the tenant's
// barrier, and serves every acknowledged write from the home again.
func TestTenantHome_StandaloneSurvivesKill(t *testing.T) {
	node := startStandaloneModeNodeWithConfig(t, "pebble", withHarnessVolumePool(t, ""))
	proto := multiProtocols[0]
	createVolumePoolCLI(t, node.cli, node.cliArgsFor(proto), "harness")

	const tenantID, db = "kill-survivor", "ledger"
	createTenant(t, node, proto, tenantID, "Kill Survivor", "barrier", true)
	certPath, keyPath := provisionTenantIdentity(t, node, tenantID, "kv-user", dataPlanePermissions)
	conn := tenantCLIArgsForProto(node, proto, certPath, keyPath)
	if out, err := runQRDB(t, node.cli, conn, "database", "create", db); err != nil {
		t.Fatalf("database create %s: %v\noutput: %s", db, err, out)
	}
	written := map[string]string{"k1": "acknowledged-1", "k2": "acknowledged-2", "k3": "acknowledged-3"}
	for key, value := range written {
		if out, err := runQRDBRetryingUnavailable(t, node.cli, conn, "--database", db, "kv", "put", key, value); err != nil {
			t.Fatalf("kv put %s: %v\noutput: %s", key, err, out)
		}
	}

	killNode(t, node.proc)
	// startAgain waits for a raft node host a standalone daemon has none
	// of; the standalone restart is the boot steps startStandaloneModeNode
	// takes, on the same arguments and data directory.
	node.proc = startNode(t, node.bin, node.startArgs, "[standalone kill-survivor] ")
	waitForBarrierStatusReachable(t, node.ca, node.restPort, 90*time.Second)
	node.unsealOrDumpCluster(t)
	waitForAdmin(t, node.ca.Pool, node.restPort, 90*time.Second)
	waitForCLIProtoReady(t, node, proto, 60*time.Second)

	for key, value := range written {
		out, err := runQRDBRetryingUnavailable(t, node.cli, conn, "--database", db, "kv", "get", key)
		if err != nil || strings.TrimSpace(out) != value {
			t.Fatalf("after the kill, kv get %s = %q (err=%v), want %q", key, out, err, value)
		}
	}
}
