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

package service

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

func TestRebalanceService_ExecuteRebalance_ResultError(t *testing.T) {
	resultErr := errors.New("raft rejection")
	host := &mockHost{
		// NodeHostInfo must return the shard with nodes so the loop finds it.
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{
						ShardID: 1,
						Nodes:   map[uint64]string{1: "localhost:9100"},
					},
				},
			}
		},
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{Err: resultErr}), nil
		},
	}
	svc := NewRebalanceService(host)
	plan := &RebalancePlanResult{
		Moves: []RebalanceMovePlan{
			{
				ShardID:  1,
				FromNode: "localhost:9100",
				ToNode:   "localhost:9200",
			},
		},
	}
	result, err := svc.ExecuteRebalance(context.Background(), plan)
	if err != nil {
		t.Fatalf("ExecuteRebalance: %v", err)
	}
	// The failed counter should increment.
	if result.MovesFailed == 0 {
		t.Fatal("expected at least one failed move")
	}
}
