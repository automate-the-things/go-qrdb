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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// mockAdminServicer implements service.AdminServicer with an embedded
// interface for methods not under test and function fields for the node
// status and shard Raft state the etcd listener reads.
type mockAdminServicer struct {
	service.AdminServicer
	statusFn        func(ctx context.Context) (*service.StatusInfo, error)
	getShardStateFn func(ctx context.Context, shardID uint64) (*service.ShardStateResponse, error)
}

func (m *mockAdminServicer) Status(ctx context.Context) (*service.StatusInfo, error) {
	if m.statusFn != nil {
		return m.statusFn(ctx)
	}
	return nil, errors.New("not implemented")
}

func (m *mockAdminServicer) GetShardState(ctx context.Context, shardID uint64) (*service.ShardStateResponse, error) {
	if m.getShardStateFn != nil {
		return m.getShardStateFn(ctx, shardID)
	}
	return nil, errors.New("not implemented")
}

// nodeHolding returns an admin mock whose node holds the given shards.
func nodeHolding(shards ...quicraft.ShardInfo) *mockAdminServicer {
	return &mockAdminServicer{
		statusFn: func(_ context.Context) (*service.StatusInfo, error) {
			return &service.StatusInfo{Shards: shards}, nil
		},
	}
}

// twoGroupNode holds serving group 7 (replicas 100 and 200) and an unrelated
// group 9 (replicas 100 and 300) on the same host.
func twoGroupNode() *mockAdminServicer {
	return nodeHolding(
		quicraft.ShardInfo{
			ShardID:   9,
			ReplicaID: 100,
			Nodes:     map[uint64]string{100: "10.0.0.1:5000", 300: "10.0.0.3:5000"},
		},
		quicraft.ShardInfo{
			ShardID:   7,
			ReplicaID: 100,
			Nodes:     map[uint64]string{200: "10.0.0.2:5000", 100: "10.0.0.1:5000"},
		},
	)
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %v error, got nil", want)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T: %v", err, err)
	}
	if st.Code() != want {
		t.Errorf("code = %v, want %v (%v)", st.Code(), want, err)
	}
}

func TestClusterServer_MemberList_ServingGroupOnly(t *testing.T) {
	s := &clusterServer{adminSvc: twoGroupNode(), clusterID: 42, memberID: 1, shardID: 7}

	resp, err := s.MemberList(context.Background(), &pb.MemberListRequest{})
	if err != nil {
		t.Fatalf("MemberList returned unexpected error: %v", err)
	}
	if got := len(resp.Members); got != 2 {
		t.Fatalf("len(Members) = %d, want 2 (serving group 7 only)", got)
	}
	// Members come back in replica-ID order; replica 300 of group 9 is absent.
	if resp.Members[0].ID != 100 || resp.Members[1].ID != 200 {
		t.Errorf("member IDs = [%d %d], want [100 200]", resp.Members[0].ID, resp.Members[1].ID)
	}
	if resp.Header == nil {
		t.Fatal("response header is nil")
	}
	if resp.Header.ClusterId != 42 {
		t.Errorf("Header.ClusterId = %d, want 42", resp.Header.ClusterId)
	}
	if resp.Header.MemberId != 100 {
		t.Errorf("Header.MemberId = %d, want the host's replica 100", resp.Header.MemberId)
	}
}

func TestClusterServer_MemberList_MemberFields(t *testing.T) {
	admin := nodeHolding(quicraft.ShardInfo{
		ShardID:   1,
		ReplicaID: 10,
		Nodes:     map[uint64]string{10: "10.0.0.1:5000"},
	})
	s := &clusterServer{adminSvc: admin, clusterID: 1, memberID: 10, shardID: 1}

	resp, err := s.MemberList(context.Background(), &pb.MemberListRequest{})
	if err != nil {
		t.Fatalf("MemberList returned unexpected error: %v", err)
	}
	if got := len(resp.Members); got != 1 {
		t.Fatalf("len(Members) = %d, want 1", got)
	}
	m := resp.Members[0]
	if m.ID != 10 {
		t.Errorf("Member.ID = %d, want 10", m.ID)
	}
	if m.Name != "10.0.0.1:5000" {
		t.Errorf("Member.Name = %q, want %q", m.Name, "10.0.0.1:5000")
	}
	if len(m.PeerURLs) != 1 || m.PeerURLs[0] != "10.0.0.1:5000" {
		t.Errorf("Member.PeerURLs = %v, want [10.0.0.1:5000]", m.PeerURLs)
	}
	if len(m.ClientURLs) != 1 || m.ClientURLs[0] != "10.0.0.1:5000" {
		t.Errorf("Member.ClientURLs = %v, want [10.0.0.1:5000]", m.ClientURLs)
	}
}

func TestClusterServer_MemberList_GroupNotHeld(t *testing.T) {
	s := &clusterServer{adminSvc: twoGroupNode(), clusterID: 1, memberID: 1, shardID: 8}
	_, err := s.MemberList(context.Background(), &pb.MemberListRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestClusterServer_MemberList_NoServingGroup(t *testing.T) {
	s := &clusterServer{adminSvc: twoGroupNode(), clusterID: 1, memberID: 1}
	_, err := s.MemberList(context.Background(), &pb.MemberListRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestClusterServer_MemberList_NilAdminService(t *testing.T) {
	s := &clusterServer{adminSvc: nil, clusterID: 1, memberID: 10, shardID: 1}
	_, err := s.MemberList(context.Background(), &pb.MemberListRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestClusterServer_MemberList_StatusError(t *testing.T) {
	admin := &mockAdminServicer{
		statusFn: func(_ context.Context) (*service.StatusInfo, error) {
			return nil, errors.New("raft timeout")
		},
	}
	s := &clusterServer{adminSvc: admin, clusterID: 1, memberID: 10, shardID: 1}
	_, err := s.MemberList(context.Background(), &pb.MemberListRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestClusterServer_MemberList_NilRequest(t *testing.T) {
	s := &clusterServer{adminSvc: twoGroupNode(), clusterID: 1, memberID: 1, shardID: 9}
	resp, err := s.MemberList(context.Background(), nil)
	if err != nil {
		t.Fatalf("MemberList with nil request returned unexpected error: %v", err)
	}
	if got := len(resp.Members); got != 2 {
		t.Errorf("len(Members) = %d, want 2", got)
	}
}

func TestClusterServer_UnimplementedMethods(t *testing.T) {
	tests := []struct {
		name string
		call func(s *clusterServer) error
	}{
		{
			name: "MemberAdd",
			call: func(s *clusterServer) error {
				_, err := s.MemberAdd(context.Background(), &pb.MemberAddRequest{})
				return err
			},
		},
		{
			name: "MemberRemove",
			call: func(s *clusterServer) error {
				_, err := s.MemberRemove(context.Background(), &pb.MemberRemoveRequest{})
				return err
			},
		},
		{
			name: "MemberUpdate",
			call: func(s *clusterServer) error {
				_, err := s.MemberUpdate(context.Background(), &pb.MemberUpdateRequest{})
				return err
			},
		},
		{
			name: "MemberPromote",
			call: func(s *clusterServer) error {
				_, err := s.MemberPromote(context.Background(), &pb.MemberPromoteRequest{})
				return err
			},
		},
	}

	s := &clusterServer{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call(s)
			if err == nil {
				t.Fatalf("%s: expected error, got nil", tt.name)
			}
			st, ok := status.FromError(err)
			if !ok {
				t.Fatalf("%s: expected gRPC status error, got %T: %v", tt.name, err, err)
			}
			if st.Code() != codes.Unimplemented {
				t.Errorf("%s: code = %v, want %v", tt.name, st.Code(), codes.Unimplemented)
			}
			if st.Message() == "" {
				t.Errorf("%s: expected non-empty error message", tt.name)
			}
		})
	}
}

func TestClusterServer_UnimplementedMethods_NilRequests(t *testing.T) {
	tests := []struct {
		name string
		call func(s *clusterServer) error
	}{
		{
			name: "MemberAdd_nil",
			call: func(s *clusterServer) error {
				_, err := s.MemberAdd(context.Background(), nil)
				return err
			},
		},
		{
			name: "MemberRemove_nil",
			call: func(s *clusterServer) error {
				_, err := s.MemberRemove(context.Background(), nil)
				return err
			},
		},
		{
			name: "MemberUpdate_nil",
			call: func(s *clusterServer) error {
				_, err := s.MemberUpdate(context.Background(), nil)
				return err
			},
		},
		{
			name: "MemberPromote_nil",
			call: func(s *clusterServer) error {
				_, err := s.MemberPromote(context.Background(), nil)
				return err
			},
		},
	}

	s := &clusterServer{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call(s)
			if err == nil {
				t.Fatalf("%s: expected error, got nil", tt.name)
			}
			st, ok := status.FromError(err)
			if !ok {
				t.Fatalf("%s: expected gRPC status error, got %T: %v", tt.name, err, err)
			}
			if st.Code() != codes.Unimplemented {
				t.Errorf("%s: code = %v, want %v", tt.name, st.Code(), codes.Unimplemented)
			}
		})
	}
}
