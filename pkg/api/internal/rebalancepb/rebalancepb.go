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

// Package rebalancepb converts a rebalance execution result to its protobuf
// wire form, shared by the gRPC and QUIC servers so both report it alike.
package rebalancepb

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ExecutionToProto converts r to its wire form. A nil r converts to nil.
func ExecutionToProto(r *service.RebalanceExecutionResult) *pb.RebalanceExecutionResponse {
	if r == nil {
		return nil
	}
	resp := &pb.RebalanceExecutionResponse{
		MovesCompleted: int32(r.MovesCompleted),
		MovesFailed:    int32(r.MovesFailed),
		DurationNs:     int64(r.Duration),
		FinalImbalance: r.FinalImbalance,
	}
	if len(r.Failures) > 0 {
		resp.Failures = make([]*pb.RebalanceMoveFailure, len(r.Failures))
		for i, f := range r.Failures {
			resp.Failures[i] = &pb.RebalanceMoveFailure{
				ShardId:  f.ShardID,
				FromNode: f.FromNode,
				ToNode:   f.ToNode,
				Step:     f.Step,
				Error:    f.Error,
			}
		}
	}
	return resp
}
