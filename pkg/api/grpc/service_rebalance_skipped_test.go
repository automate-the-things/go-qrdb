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

package grpc

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestRebalancePlanToProto_CarriesSkippedMoves is the Codex finding on
// #1517: the planner's refused moves and their reasons reach the wire.
func TestRebalancePlanToProto_CarriesSkippedMoves(t *testing.T) {
	out := rebalancePlanToProto(&service.RebalancePlanResult{
		Skipped: []service.RebalanceSkippedMove{
			{ShardID: 7, FromNode: "a", ToNode: "b", Reason: "serving set"},
			{ShardID: 9, FromNode: "a", ToNode: "c", Reason: "home group", Err: errors.New("never moves")},
		},
	})
	got := out.GetSkipped()
	if len(got) != 2 {
		t.Fatalf("skipped = %v, want 2 entries", got)
	}
	if got[0].GetShardId() != 7 || got[0].GetFromNode() != "a" || got[0].GetToNode() != "b" ||
		got[0].GetReason() != "serving set" || got[0].GetError() != "" {
		t.Fatalf("skipped[0] = %v", got[0])
	}
	if got[1].GetReason() != "home group" || got[1].GetError() != "never moves" {
		t.Fatalf("skipped[1] = %v", got[1])
	}
	if s := rebalancePlanToProto(&service.RebalancePlanResult{}).GetSkipped(); s != nil {
		t.Fatalf("skipped of a plan with none = %v, want nil", s)
	}
}
