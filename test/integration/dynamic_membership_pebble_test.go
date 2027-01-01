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
	"net/http"
	"testing"
	"time"
)

// Dynamic membership registers each node with a lease-attached put. The
// default pebble state machine applies that put but keeps no revision
// history to read it back at, which used to fail the registration after it
// had applied -- and with it the node's startup. Every node of a pebble
// cluster must now register and stay up.
func TestCluster_DynamicMembershipOnPebble(t *testing.T) {
	adminPorts, _, ca, logs := startThreeNodeClusterLogged(t, "pebble", "--discovery-dynamic-membership")

	deadline := time.Now().Add(30 * time.Second)
	for i, l := range logs {
		if !pollUntil(time.Until(deadline), 200*time.Millisecond, func() bool {
			if l.Contains("failed to register self") {
				t.Fatalf("node %d failed to register its membership on the pebble state machine", i+1)
			}
			return l.Contains("registered cluster member")
		}) {
			t.Fatalf("node %d never registered its membership", i+1)
		}
	}
	for i, l := range logs {
		if l.Contains("failed to register self") {
			t.Fatalf("node %d failed to register its membership on the pebble state machine", i+1)
		}
		if code := httpHealth(t, ca.Pool, adminPorts[i]); code != http.StatusOK {
			t.Fatalf("node %d: health=%d after registering, want 200", i+1, code)
		}
	}
}
