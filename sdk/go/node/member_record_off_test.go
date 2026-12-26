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

package node

import (
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestStartMemberRecord_NoFeatureClient: with no feature client there is
// nothing to publish through, so no advertiser is started and stopping is
// clean. It lives apart from member_record_test.go, whose raft build
// constraint would drop it from every other tag set.
func TestStartMemberRecord_NoFeatureClient(t *testing.T) {
	n := &Node{}
	n.startMemberRecord(nil, qrdbconfig.DefaultConfig())
	if err := n.stopMemberRecord(); err != nil {
		t.Fatalf("stopMemberRecord: %v", err)
	}
	if n.memberAdv.Load() != nil {
		t.Fatal("no advertiser may be published without a feature client")
	}
}
