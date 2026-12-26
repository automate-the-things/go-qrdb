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

package rest

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestRebalancePlanToResponse_CarriesSkippedMoves is the Codex finding on
// #1517: the planner's refused moves and their reasons reach the wire.
func TestRebalancePlanToResponse_CarriesSkippedMoves(t *testing.T) {
	resp := rebalancePlanToResponse(&service.RebalancePlanResult{
		Skipped: []service.RebalanceSkippedMove{
			{ShardID: 7, FromNode: "a", ToNode: "b", Reason: "serving set"},
			{ShardID: 9, FromNode: "a", ToNode: "c", Reason: "home group", Err: errors.New("never moves")},
		},
	})
	if len(resp.Skipped) != 2 {
		t.Fatalf("skipped = %+v, want 2 entries", resp.Skipped)
	}
	if s := resp.Skipped[0]; s.ShardID != 7 || s.FromNode != "a" || s.ToNode != "b" || s.Reason != "serving set" || s.Error != "" {
		t.Fatalf("skipped[0] = %+v", s)
	}
	if s := resp.Skipped[1]; s.Reason != "home group" || s.Error != "never moves" {
		t.Fatalf("skipped[1] = %+v", s)
	}
	body, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(body), `"skipped":[{"shard_id":7`) || !strings.Contains(string(body), `"error":"never moves"`) {
		t.Fatalf("wire body lacks the skipped moves: %s", body)
	}
}
