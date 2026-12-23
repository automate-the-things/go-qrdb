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

// Package rebalanceconv converts a rebalance execution result from its
// protobuf wire form, shared by the gRPC, QUIC and Unix-socket transports so
// each reports it alike.
package rebalanceconv

import (
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ResultFromProto converts resp to the transport's result. A nil resp
// converts to a zero result, as its getters read.
func ResultFromProto(resp *pb.RebalanceExecutionResponse) *transport.RebalanceResult {
	r := &transport.RebalanceResult{
		MovesCompleted: int(resp.GetMovesCompleted()),
		MovesFailed:    int(resp.GetMovesFailed()),
		Duration:       time.Duration(resp.GetDurationNs()),
		FinalImbalance: resp.GetFinalImbalance(),
	}
	if fs := resp.GetFailures(); len(fs) > 0 {
		r.Failures = make([]transport.RebalanceMoveFailure, len(fs))
		for i, f := range fs {
			r.Failures[i] = transport.RebalanceMoveFailure{
				ShardID:  f.GetShardId(),
				FromNode: f.GetFromNode(),
				ToNode:   f.GetToNode(),
				Step:     f.GetStep(),
				Error:    f.GetError(),
			}
		}
	}
	return r
}
