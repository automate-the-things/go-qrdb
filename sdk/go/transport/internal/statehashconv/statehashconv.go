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

// Package statehashconv converts replica state hashes from the protobuf
// message to the transport-neutral type. The gRPC, Unix and QUIC transports
// receive the same protobuf message, so the mapping lives here once. It is
// internal: only the transport implementations may import it.
package statehashconv

import (
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// FromProto converts a protobuf response, carrying every field. A nil
// response converts to an empty one rather than nil, so a caller never has
// to tell "no replicas" from "no answer".
func FromProto(r *pb.GetStateHashesResponse) *transport.StateHashesResponse {
	out := &transport.StateHashesResponse{
		NodeID:   r.GetNodeId(),
		Replicas: make([]transport.ReplicaStateHash, 0, len(r.GetReplicas())),
	}
	for _, rep := range r.GetReplicas() {
		out.Replicas = append(out.Replicas, transport.ReplicaStateHash{
			TenantID:     rep.GetTenantId(),
			ShardID:      rep.GetShardId(),
			ReplicaID:    rep.GetReplicaId(),
			AppliedIndex: rep.GetAppliedIndex(),
			Records:      rep.GetRecords(),
			Hash:         rep.GetHash(),
			Error:        rep.GetError(),
		})
	}
	return out
}
