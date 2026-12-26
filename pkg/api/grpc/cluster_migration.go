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
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
)

// ClusterMigrationToProto converts a barrier's cluster migration report to
// its wire form, shared by the gRPC and native QUIC servers. nil, no
// migration in progress, stays nil: the field is absent.
func ClusterMigrationToProto(r *clustermig.Report) *pb.ClusterMigrationState {
	if r == nil {
		return nil
	}
	out := &pb.ClusterMigrationState{
		Unconfirmed: r.Unconfirmed,
		Target:      string(r.Target),
		Generation:  r.Generation,
		Acked:       int32(r.Acked),
		Total:       int32(r.Total),
	}
	for _, n := range r.Nodes {
		out.Nodes = append(out.Nodes, &pb.ClusterMigrationNode{
			NodeId:   n.NodeID,
			Step:     string(n.Step),
			Phase:    string(n.Phase),
			Attempts: int32(n.Attempts),
			Detail:   n.Detail,
		})
	}
	return out
}
