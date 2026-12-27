//go:build qrdb_etcd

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

package etcd

import (
	"context"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// clusterServer implements etcdserverpb.ClusterServer by delegating
// to qrdb's AdminServicer scoped to the database's shard.
type clusterServer struct {
	pb.UnimplementedClusterServer
	adminSvc  service.AdminServicer
	clusterID uint64
	memberID  uint64
	// shardID is the Raft group that serves the listener's database;
	// MemberList lists that group's members and no other group's.
	shardID uint64
}

// MemberList returns the cluster membership. Peers from all loaded
// shards are flattened into a single etcd-compatible member list.
func (s *clusterServer) MemberList(ctx context.Context, _ *pb.MemberListRequest) (*pb.MemberListResponse, error) {
	si, err := servingShard(ctx, s.adminSvc, s.shardID)
	if err != nil {
		return nil, err
	}
	return &pb.MemberListResponse{
		Header:  responseHeader(s.clusterID, si.ReplicaID, 0, 0),
		Members: groupMembers(si),
	}, nil
}

// MemberAdd adds a member to the cluster. Not supported through the
// etcd API; use the qrdb admin API instead.
func (s *clusterServer) MemberAdd(_ context.Context, _ *pb.MemberAddRequest) (*pb.MemberAddResponse, error) {
	return nil, status.Error(codes.Unimplemented, "member add: use qrdb admin API")
}

// MemberRemove removes a member from the cluster. Not supported through
// the etcd API; use the qrdb admin API instead.
func (s *clusterServer) MemberRemove(_ context.Context, _ *pb.MemberRemoveRequest) (*pb.MemberRemoveResponse, error) {
	return nil, status.Error(codes.Unimplemented, "member remove: use qrdb admin API")
}

// MemberUpdate updates a member's configuration. Not supported through
// the etcd API; use the qrdb admin API instead.
func (s *clusterServer) MemberUpdate(_ context.Context, _ *pb.MemberUpdateRequest) (*pb.MemberUpdateResponse, error) {
	return nil, status.Error(codes.Unimplemented, "member update: use qrdb admin API")
}

// MemberPromote promotes a learner member. Not supported through the
// etcd API; use the qrdb admin API instead.
func (s *clusterServer) MemberPromote(_ context.Context, _ *pb.MemberPromoteRequest) (*pb.MemberPromoteResponse, error) {
	return nil, status.Error(codes.Unimplemented, "member promote: use qrdb admin API")
}
