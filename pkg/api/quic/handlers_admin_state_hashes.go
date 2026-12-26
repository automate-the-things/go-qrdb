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
	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/statehashpb"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// handleGetStateHashes unmarshals a GetStateHashesRequest and answers with
// the applied index and state digest of every selected replica this node
// runs, as a GetStateHashesResponse. The method requires admin:state_hash
// (ScopeCross: system tenant only).
func (s *Server) handleGetStateHashes(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.GetStateHashesRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	hasher, ok := s.adminSvc.(service.ReplicaStateHasher)
	if !ok {
		return nil, &service.ReplicaStateHashesUnsupportedError{}
	}
	hashes, err := hasher.StateHashes(ctx, req.GetShardIds())
	if err != nil {
		return nil, err
	}
	resp, err := proto.Marshal(statehashpb.ToProto(hashes))
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
