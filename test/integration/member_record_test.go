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
	"testing"
	"time"
)

// TestCluster_StaticClusterPublishesMemberRecords: every raft-mode node
// publishes its lease-backed member record -- its Raft address and the API
// endpoints it serves -- without --discovery-dynamic-membership. Replica forwarding
// resolves its targets from these records, so a default static cluster must
// carry one per node. No node runs the dynamic-membership manager.
//
// "member record published" is logged by qrdbd only after the node
// advertiser's synchronous registration succeeded. The generic "registered
// cluster member" line proves nothing here: the feature gate publishes its
// own advertisement through the same cluster.Advertiser and logs it too.
func TestCluster_StaticClusterPublishesMemberRecords(t *testing.T) {
	_, _, _, logs := startThreeNodeClusterLogged(t, "pebble")

	deadline := time.Now().Add(30 * time.Second)
	for i, l := range logs {
		if !pollUntil(time.Until(deadline), 200*time.Millisecond, func() bool {
			if l.Contains("failed to register self") {
				t.Fatalf("node %d failed to publish its member record", i+1)
			}
			return l.Contains("member record published")
		}) {
			t.Fatalf("node %d never published its member record without --discovery-dynamic-membership", i+1)
		}
		if l.Contains("dynamic membership manager started") {
			t.Fatalf("node %d started the dynamic-membership manager it was not asked for", i+1)
		}
	}
}
