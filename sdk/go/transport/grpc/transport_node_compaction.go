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
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/compactionconv"
)

// NodeCompaction returns the platform's node-keyspace compaction policy by
// calling the GetNodeCompaction gRPC method.
func (t *Transport) NodeCompaction(ctx context.Context) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.GetNodeCompaction(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("NodeCompaction", err)
	}
	return compactionconv.FromProto(resp.GetCompaction()), nil
}

// SetNodeCompaction sets the platform's node-keyspace compaction policy by
// calling the SetNodeCompaction gRPC method.
func (t *Transport) SetNodeCompaction(ctx context.Context, policy *transport.DatabaseCompactionConfig) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.SetNodeCompaction(ctx, &pb.SetNodeCompactionRequest{Compaction: compactionconv.ToProto(policy)})
	if err != nil {
		return nil, mapGRPCError("SetNodeCompaction", err)
	}
	return compactionconv.FromProto(resp.GetCompaction()), nil
}
