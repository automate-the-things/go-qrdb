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

// Package sealconv converts a barrier's cluster seal state and cluster
// migration into the transport-neutral transport.ClusterSeal and
// transport.ClusterMigration: from the protobuf the gRPC, Unix
// and QUIC transports exchange, and from the service report the embedded
// transport holds. It is internal: only the transport implementations may
// import it.
package sealconv

import (
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// FromProto converts a protobuf ClusterSealState; nil is the inactive state.
func FromProto(s *pb.ClusterSealState) *transport.ClusterSeal {
	if s == nil {
		return &transport.ClusterSeal{}
	}
	return &transport.ClusterSeal{
		Active:          s.GetActive(),
		Sealed:          s.GetSealed(),
		Epoch:           s.GetEpoch(),
		Principal:       s.GetPrincipal(),
		PrincipalTenant: s.GetPrincipalTenant(),
		Node:            s.GetNode(),
		At:              s.GetAt(),
		Local:           s.GetLocal(),
	}
}

// FromReport converts a service cluster seal report; nil is the inactive
// state.
func FromReport(r *clusterseal.Report) *transport.ClusterSeal {
	if r == nil {
		return &transport.ClusterSeal{}
	}
	out := &transport.ClusterSeal{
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

// MigrationFromProto converts a protobuf ClusterMigrationState; nil, no
// migration in progress, stays nil.
func MigrationFromProto(s *pb.ClusterMigrationState) *transport.ClusterMigration {
	if s == nil {
		return nil
	}
	out := &transport.ClusterMigration{
		Unconfirmed: s.GetUnconfirmed(),
		Target:      s.GetTarget(),
		Generation:  s.GetGeneration(),
		Acked:       int(s.GetAcked()),
		Total:       int(s.GetTotal()),
	}
	for _, n := range s.GetNodes() {
		out.Nodes = append(out.Nodes, transport.ClusterMigrationNode{
			NodeID:   n.GetNodeId(),
			Step:     n.GetStep(),
			Phase:    n.GetPhase(),
			Attempts: int(n.GetAttempts()),
			Detail:   n.GetDetail(),
		})
	}
	return out
}

// MigrationFromReport converts a service cluster migration report; nil, no
// migration in progress, stays nil.
func MigrationFromReport(r *clustermig.Report) *transport.ClusterMigration {
	if r == nil {
		return nil
	}
	out := &transport.ClusterMigration{
		Unconfirmed: r.Unconfirmed,
		Target:      string(r.Target),
		Generation:  r.Generation,
		Acked:       r.Acked,
		Total:       r.Total,
	}
	for _, n := range r.Nodes {
		out.Nodes = append(out.Nodes, transport.ClusterMigrationNode{
			NodeID:   n.NodeID,
			Step:     string(n.Step),
			Phase:    string(n.Phase),
			Attempts: n.Attempts,
			Detail:   n.Detail,
		})
	}
	return out
}
