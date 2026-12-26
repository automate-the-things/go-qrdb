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

package rebalanceconv

import (
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestResultFromProto_Nil(t *testing.T) {
	got := ResultFromProto(nil)
	if got == nil || got.MovesCompleted != 0 || got.MovesFailed != 0 || got.Failures != nil {
		t.Fatalf("ResultFromProto(nil) = %+v, want zero result", got)
	}
}

func TestResultFromProto_CarriesFailures(t *testing.T) {
	got := ResultFromProto(&pb.RebalanceExecutionResponse{
		MovesCompleted: 2,
		MovesFailed:    1,
		DurationNs:     int64(3 * time.Second),
		FinalImbalance: 0.5,
		Failures: []*pb.RebalanceMoveFailure{{
			ShardId: 9, FromNode: "a:1", ToNode: "b:2", Step: "remove-node", Error: "boom",
		}},
	})
	if got.MovesCompleted != 2 || got.MovesFailed != 1 || got.Duration != 3*time.Second || got.FinalImbalance != 0.5 {
		t.Fatalf("counters not carried: %+v", got)
	}
	want := transport.RebalanceMoveFailure{ShardID: 9, FromNode: "a:1", ToNode: "b:2", Step: "remove-node", Error: "boom"}
	if len(got.Failures) != 1 || got.Failures[0] != want {
		t.Fatalf("failures = %+v, want [%+v]", got.Failures, want)
	}
}
