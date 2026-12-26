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

// Package statehashpb converts a node's replica state hashes from the service
// type to the protobuf message the gRPC, Unix and QUIC transports carry, so
// those transports cannot drift apart on the mapping.
package statehashpb

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ToProto converts a StateHashesResponse to its GetStateHashesResponse; nil
// converts to an empty response.
func ToProto(r *service.StateHashesResponse) *pb.GetStateHashesResponse {
	if r == nil {
		return &pb.GetStateHashesResponse{}
	}
	out := &pb.GetStateHashesResponse{
		NodeId:   r.NodeID,
		Replicas: make([]*pb.ReplicaStateHash, 0, len(r.Replicas)),
	}
	for _, rep := range r.Replicas {
		out.Replicas = append(out.Replicas, &pb.ReplicaStateHash{
			TenantId:     rep.TenantID,
			ShardId:      rep.ShardID,
			ReplicaId:    rep.ReplicaID,
			AppliedIndex: rep.AppliedIndex,
			Records:      rep.Records,
			Hash:         rep.Hash,
			Error:        rep.Error,
		})
	}
	return out
}
