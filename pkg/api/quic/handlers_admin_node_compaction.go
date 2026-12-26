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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/compactionpb"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
)

// handleGetNodeCompaction returns the platform's node-keyspace compaction
// policy as a NodeCompactionResponse. The method requires
// admin:node_compaction (ScopeCross: system tenant only).
func (s *Server) handleGetNodeCompaction(ctx context.Context, _ []byte) ([]byte, error) {
	policy, err := s.adminSvc.NodeCompaction(ctx)
	if err != nil {
		return nil, err
	}
	return marshalNodeCompaction(policy)
}

// handleSetNodeCompaction unmarshals a SetNodeCompactionRequest, sets the
// platform's node-keyspace compaction policy -- an unset compaction turns it
// off -- and answers with the policy now in force. The method requires
// admin:node_compaction (ScopeCross: system tenant only).
func (s *Server) handleSetNodeCompaction(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.SetNodeCompactionRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	policy := compactionpb.FromProto(req.GetCompaction())
	if err := s.adminSvc.SetNodeCompaction(ctx, policy); err != nil {
		return nil, err
	}
	return marshalNodeCompaction(policy.Normalized())
}

func marshalNodeCompaction(policy *compaction.Policy) ([]byte, error) {
	resp, err := proto.Marshal(&pb.NodeCompactionResponse{Compaction: compactionpb.ToProto(policy)})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
