//go:build qrdb_etcd

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package etcd

import (
	"context"
	"sync"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// maintenanceServer implements etcdserverpb.MaintenanceServer.
type maintenanceServer struct {
	pb.UnimplementedMaintenanceServer
	adminSvc  service.AdminServicer
	mvccSvc   service.MVCCKVServicer
	clusterID uint64
	memberID  uint64
	// shardID is the Raft group that serves the listener's database; Status
	// reports that group, never the node as a whole.
	shardID uint64

	// sizeMu guards the database size Status last walked the keyspace for and
	// the revision it walked at. A Status at an unchanged revision answers
	// from them without walking again.
	sizeMu  sync.Mutex
	sizeRev int64
	size    int64
}

// databaseSize returns the database's size at its current revision and that
// revision. It reads the revision with a one-key read and walks the keyspace,
// pinned to that revision, only when the revision differs from the one the
// cached size was walked at.
func (s *maintenanceServer) databaseSize(ctx context.Context) (int64, int64, error) {
	rev, err := currentRevision(ctx, s.mvccSvc)
	if err != nil {
		return 0, 0, err
	}
	s.sizeMu.Lock()
	if s.sizeRev != 0 && s.sizeRev == rev {
		size := s.size
		s.sizeMu.Unlock()
		return size, rev, nil
	}
	s.sizeMu.Unlock()
	size, err := databaseSize(ctx, s.mvccSvc, rev)
	if err != nil {
		return 0, 0, err
	}
	s.sizeMu.Lock()
	if rev >= s.sizeRev {
		s.sizeRev, s.size = rev, size
	}
	s.sizeMu.Unlock()
	return size, rev, nil
}

// Status returns the status of the server including the current MVCC
// revision and Raft state.
func (s *maintenanceServer) Status(ctx context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	si, err := servingShard(ctx, s.adminSvc, s.shardID)
	if err != nil {
		return nil, err
	}
	// ShardInfo.Term is the term of the group's last leadership change; the
	// shard's Raft state carries its current term, and its leader as the
	// host sees it now.
	state, err := s.adminSvc.GetShardState(ctx, s.shardID)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "serving group %d: %v", s.shardID, err)
	}
	if s.mvccSvc == nil {
		return nil, status.Error(codes.Unavailable, "mvcc service not configured")
	}
	size, rev, err := s.databaseSize(ctx)
	if err != nil {
		return nil, revisionStatus("status", err)
	}
	var leader uint64
	if state.HasLeader {
		leader = state.LeaderID
	}
	return &pb.StatusResponse{
		Header:           responseHeader(s.clusterID, si.ReplicaID, rev, state.Term),
		Version:          ServerVersion,
		DbSize:           size,
		DbSizeInUse:      size,
		Leader:           leader,
		RaftIndex:        si.LastApplied,
		RaftAppliedIndex: si.LastApplied,
		RaftTerm:         state.Term,
		IsLearner:        si.IsObserver,
	}, nil
}

// Defragment triggers a defragmentation operation. Returns immediately
// as qrdb uses PebbleDB which handles compaction automatically.
func (s *maintenanceServer) Defragment(_ context.Context, _ *pb.DefragmentRequest) (*pb.DefragmentResponse, error) {
	return &pb.DefragmentResponse{
		Header: responseHeader(s.clusterID, s.memberID, 0, 0),
	}, nil
}

// Alarm handles alarm get/activate/deactivate requests. Returns an
// empty alarm list as qrdb does not implement the etcd alarm system.
func (s *maintenanceServer) Alarm(_ context.Context, _ *pb.AlarmRequest) (*pb.AlarmResponse, error) {
	return &pb.AlarmResponse{
		Header: responseHeader(s.clusterID, s.memberID, 0, 0),
	}, nil
}

// Hash returns the hash of the backend. Not supported through the
// etcd API.
func (s *maintenanceServer) Hash(_ context.Context, _ *pb.HashRequest) (*pb.HashResponse, error) {
	return nil, status.Error(codes.Unimplemented, "hash not supported")
}

// HashKV returns the hash of the KV backend for a given revision. Not
// supported through the etcd API.
func (s *maintenanceServer) HashKV(_ context.Context, _ *pb.HashKVRequest) (*pb.HashKVResponse, error) {
	return nil, status.Error(codes.Unimplemented, "hash kv not supported")
}

// Snapshot streams the entire backend snapshot. Not supported through
// the etcd API; use the qrdb admin API instead.
func (s *maintenanceServer) Snapshot(_ *pb.SnapshotRequest, _ pb.Maintenance_SnapshotServer) error {
	return status.Error(codes.Unimplemented, "snapshot: use qrdb admin API")
}

// MoveLeader transfers leadership to another member. Not supported
// through the etcd API; use the qrdb admin API instead.
func (s *maintenanceServer) MoveLeader(_ context.Context, _ *pb.MoveLeaderRequest) (*pb.MoveLeaderResponse, error) {
	return nil, status.Error(codes.Unimplemented, "move leader: use qrdb admin API")
}

// Downgrade manages downgrades. Not supported by qrdb.
func (s *maintenanceServer) Downgrade(_ context.Context, _ *pb.DowngradeRequest) (*pb.DowngradeResponse, error) {
	return nil, status.Error(codes.Unimplemented, "downgrade not supported")
}
