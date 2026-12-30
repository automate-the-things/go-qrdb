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
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
)

// ClusterSealToProto converts a barrier's cluster seal state to its wire
// form. A nil report is the inactive state. QUIC frames reuse it.
func ClusterSealToProto(r *clusterseal.Report) *pb.ClusterSealState {
	if r == nil {
		return &pb.ClusterSealState{}
	}
	out := &pb.ClusterSealState{
		Active:          r.Active,
		Sealed:          r.Sealed,
		Epoch:           r.Epoch,
		Principal:       r.Principal,
		PrincipalTenant: r.PrincipalTenant,
		Node:            r.Node,
		Local:           string(r.Local),
	}
	if !r.At.IsZero() {
		out.At = r.At.UTC().Format(time.RFC3339Nano)
	}
	return out
}

// BarrierClusterUnseal clears a cluster-wide seal of the node barrier. It
// unseals nothing; the node must already have unsealed itself.
func (s *qrdbServiceServer) BarrierClusterUnseal(ctx context.Context, _ *pb.BarrierClusterUnsealRequest) (*pb.ClusterSealState, error) {
	if s.barrierSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "barrier"})
	}
	report, err := s.barrierSvc.BarrierClusterUnseal(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return ClusterSealToProto(report), nil
}
