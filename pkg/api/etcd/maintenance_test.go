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
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// statusNode is a host holding serving group 7 as replica 2, with an
// unrelated group 9 beside it, whose Raft state reports term 6 and leader 3.
func statusNode() *mockAdminServicer {
	admin := nodeHolding(
		quicraft.ShardInfo{ShardID: 9, ReplicaID: 5, Term: 40, LastApplied: 9000},
		quicraft.ShardInfo{
			ShardID:     7,
			ReplicaID:   2,
			Term:        4,
			LastApplied: 321,
			Nodes:       map[uint64]string{2: "a", 3: "b"},
		},
	)
	admin.getShardStateFn = func(_ context.Context, shardID uint64) (*service.ShardStateResponse, error) {
		if shardID != 7 {
			return nil, fmt.Errorf("shard %d not asked for", shardID)
		}
		return &service.ShardStateResponse{ShardID: 7, Term: 6, LeaderID: 3, HasLeader: true}, nil
	}
	return admin
}

// keyspace returns an MVCC mock holding n keys "k0000".. with 10-byte values
// at revision rev, honouring the start key, limit and pinned revision of each
// Range the way the store does. It records the revisions Range was pinned to.
func keyspace(n int, rev int64, pinned *[]int64) *mockMVCCKVServicer {
	keys := make([]*kv.KeyValue, n)
	for i := range keys {
		keys[i] = &kv.KeyValue{Key: []byte(fmt.Sprintf("k%04d", i)), Value: bytes.Repeat([]byte("v"), 10)}
	}
	return keyspaceOf(keys, &rev, pinned)
}

// keyspaceOf is keyspace over the given keys, sorted, at the revision *rev
// reads at the time of each Range. A nil end is a single-key read, as in the
// store.
func keyspaceOf(keys []*kv.KeyValue, rev *int64, pinned *[]int64) *mockMVCCKVServicer {
	return &mockMVCCKVServicer{
		currentRevisionFn: func(context.Context) (int64, error) { return *rev, nil },
		rangeFn: func(_ context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			o := service.ApplyRangeOptions(opts)
			*pinned = append(*pinned, o.Revision)
			var out []*kv.KeyValue
			for _, k := range keys {
				in := bytes.Equal(k.Key, start)
				if end != nil {
					in = bytes.Compare(k.Key, start) >= 0 && bytes.Compare(k.Key, end) < 0
				}
				if in {
					out = append(out, k)
				}
				if o.Limit > 0 && int64(len(out)) == o.Limit {
					break
				}
			}
			return out, int64(len(out)), *rev, nil
		},
	}
}

func TestMaintenanceServer_Status_ServingGroupFields(t *testing.T) {
	var pinned []int64
	s := &maintenanceServer{
		mvccSvc:   keyspace(3, 42, &pinned),
		adminSvc:  statusNode(),
		clusterID: 10,
		memberID:  20,
		shardID:   7,
	}

	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if resp.Version != ServerVersion || ServerVersion != "3.5.13" {
		t.Errorf("Version = %q, want %q", resp.Version, "3.5.13")
	}
	// Three keys of 5 bytes with 10-byte values.
	if resp.DbSize != 45 || resp.DbSizeInUse != 45 {
		t.Errorf("DbSize, DbSizeInUse = %d, %d, want 45, 45", resp.DbSize, resp.DbSizeInUse)
	}
	if resp.Leader != 3 {
		t.Errorf("Leader = %d, want the group's leader 3", resp.Leader)
	}
	if resp.RaftTerm != 6 {
		t.Errorf("RaftTerm = %d, want the group's current term 6", resp.RaftTerm)
	}
	if resp.RaftIndex != 321 || resp.RaftAppliedIndex != 321 {
		t.Errorf("RaftIndex, RaftAppliedIndex = %d, %d, want 321, 321", resp.RaftIndex, resp.RaftAppliedIndex)
	}
	if resp.IsLearner {
		t.Error("IsLearner = true for a voting replica")
	}
	if resp.Header == nil {
		t.Fatal("response header is nil")
	}
	if resp.Header.ClusterId != 10 {
		t.Errorf("Header.ClusterId = %d, want 10", resp.Header.ClusterId)
	}
	if resp.Header.MemberId != 2 {
		t.Errorf("Header.MemberId = %d, want the host's replica 2", resp.Header.MemberId)
	}
	if resp.Header.Revision != 42 {
		t.Errorf("Header.Revision = %d, want 42", resp.Header.Revision)
	}
	if resp.Header.RaftTerm != 6 {
		t.Errorf("Header.RaftTerm = %d, want 6", resp.Header.RaftTerm)
	}
}

func TestMaintenanceServer_Status_NoLeader(t *testing.T) {
	var pinned []int64
	admin := statusNode()
	admin.getShardStateFn = func(_ context.Context, _ uint64) (*service.ShardStateResponse, error) {
		return &service.ShardStateResponse{ShardID: 7, Term: 6, LeaderID: 3, HasLeader: false}, nil
	}
	s := &maintenanceServer{mvccSvc: keyspace(0, 1, &pinned), adminSvc: admin, shardID: 7}

	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if resp.Leader != 0 {
		t.Errorf("Leader = %d, want 0 while the group has no leader", resp.Leader)
	}
	if resp.DbSize != 0 {
		t.Errorf("DbSize = %d, want 0 for an empty database", resp.DbSize)
	}
}

func TestMaintenanceServer_Status_Observer(t *testing.T) {
	var pinned []int64
	admin := statusNode()
	base := admin.statusFn
	admin.statusFn = func(ctx context.Context) (*service.StatusInfo, error) {
		info, err := base(ctx)
		if err != nil {
			return nil, err
		}
		info.Shards[1].IsObserver = true
		return info, nil
	}
	s := &maintenanceServer{mvccSvc: keyspace(1, 1, &pinned), adminSvc: admin, shardID: 7}

	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if !resp.IsLearner {
		t.Error("IsLearner = false for an observer replica")
	}
}

// TestMaintenanceServer_Status_SizeOneLiveRead checks that the database is
// summed from one Range of the live snapshot -- no limit, no sort and no
// pinned revision, so the store reads each key once -- and that the revision
// the Range reports is the one in the header.
func TestMaintenanceServer_Status_SizeOneLiveRead(t *testing.T) {
	var pinned []int64
	n := 2017
	mock := keyspace(n, 99, &pinned)
	lastOpts := new([]service.RangeOption)
	read := mock.rangeFn
	mock.rangeFn = func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
		*lastOpts = opts
		return read(ctx, start, end, opts...)
	}
	s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}

	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if want := int64(n * 15); resp.DbSize != want {
		t.Errorf("DbSize = %d, want %d", resp.DbSize, want)
	}
	if resp.Header.Revision != 99 {
		t.Errorf("Header.Revision = %d, want 99", resp.Header.Revision)
	}
	// One read; the probe is CurrentRevision, not a Range.
	if len(pinned) != 1 || pinned[0] != 0 {
		t.Fatalf("Range calls pinned to %v, want one read of the live snapshot", pinned)
	}
	if o := service.ApplyRangeOptions(*lastOpts); o.Limit != 0 || o.SortOrder != service.SortNone || o.SortTarget != service.SortByKey {
		t.Errorf("size read options = limit %d, sort %v by %v, want no limit and no sort", o.Limit, o.SortOrder, o.SortTarget)
	}
}

// TestMaintenanceServer_Status_SizeCountsKeysAboveEightFF checks that a key
// starting with eight 0xff bytes, which a client can write, is counted in
// DbSize: the size walk's end bound sorts above every client key.
func TestMaintenanceServer_Status_SizeCountsKeysAboveEightFF(t *testing.T) {
	var pinned []int64
	rev := int64(5)
	high := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	keys := []*kv.KeyValue{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: high, Value: []byte("2")},
	}
	s := &maintenanceServer{mvccSvc: keyspaceOf(keys, &rev, &pinned), adminSvc: statusNode(), shardID: 7}

	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status returned unexpected error: %v", err)
	}
	if want := int64(2 + len(high) + 1); resp.DbSize != want {
		t.Errorf("DbSize = %d, want %d counting the key %x", resp.DbSize, want, high)
	}
}

// TestMaintenanceServer_Status_SizeWalksOncePerRevision checks that Status
// walks the keyspace once per revision: a second Status at an unchanged
// revision answers from the size it walked, a changed revision walks again,
// and Status calls that overlap at one revision share a single walk.
func TestMaintenanceServer_Status_SizeWalksOncePerRevision(t *testing.T) {
	var pinned []int64
	rev := int64(10)
	n := 1003
	keys := make([]*kv.KeyValue, n)
	for i := range keys {
		keys[i] = &kv.KeyValue{Key: []byte(fmt.Sprintf("k%04d", i)), Value: bytes.Repeat([]byte("v"), 10)}
	}
	mock := keyspaceOf(keys, &rev, &pinned)
	s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}

	for i := 0; i < 2; i++ {
		resp, err := s.Status(context.Background(), &pb.StatusRequest{})
		if err != nil {
			t.Fatalf("Status %d: %v", i, err)
		}
		if want := int64(n * 15); resp.DbSize != want {
			t.Errorf("Status %d: DbSize = %d, want %d", i, resp.DbSize, want)
		}
	}
	// One walk, one read, at revision 10.
	if len(pinned) != 1 {
		t.Fatalf("reads after two Status calls at one revision = %d, want 1", len(pinned))
	}

	rev = 11
	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status at a new revision: %v", err)
	}
	if resp.Header.Revision != 11 {
		t.Errorf("Header.Revision = %d, want 11", resp.Header.Revision)
	}
	if len(pinned) != 2 {
		t.Fatalf("reads after a changed revision = %d, want 2", len(pinned))
	}

	// Overlapping calls at revision 12: the read waits until every
	// caller has probed the revision, so each of them finds the walk running.
	const callers = 8
	rev = 12
	var probes atomic.Int32
	allProbed := make(chan struct{})
	mock.currentRevisionFn = func(context.Context) (int64, error) {
		if probes.Add(1) == callers {
			close(allProbed)
		}
		return 12, nil
	}
	pages := mock.rangeFn
	mock.rangeFn = func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
		select {
		case <-allProbed:
		case <-time.After(5 * time.Second):
		}
		return pages(ctx, start, end, opts...)
	}
	var wg sync.WaitGroup
	errs := make([]error, callers)
	sizes := make([]int64, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Status(context.Background(), &pb.StatusRequest{})
			errs[i] = err
			if err == nil {
				sizes[i] = r.DbSize
			}
		}()
	}
	wg.Wait()
	for i := range callers {
		if errs[i] != nil {
			t.Fatalf("overlapping Status %d: %v", i, errs[i])
		}
		if want := int64(n * 15); sizes[i] != want {
			t.Errorf("overlapping Status %d: DbSize = %d, want %d", i, sizes[i], want)
		}
	}
	if len(pinned) != 3 {
		t.Errorf("reads after %d overlapping Status calls = %d, want 3 (one walk)", callers, len(pinned))
	}
}

func TestMaintenanceServer_Status_NoServingGroup(t *testing.T) {
	var pinned []int64
	s := &maintenanceServer{mvccSvc: keyspace(1, 1, &pinned), adminSvc: statusNode()}
	_, err := s.Status(context.Background(), &pb.StatusRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestMaintenanceServer_Status_GroupNotHeld(t *testing.T) {
	var pinned []int64
	s := &maintenanceServer{mvccSvc: keyspace(1, 1, &pinned), adminSvc: statusNode(), shardID: 8}
	_, err := s.Status(context.Background(), &pb.StatusRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestMaintenanceServer_Status_NilAdminService(t *testing.T) {
	var pinned []int64
	s := &maintenanceServer{mvccSvc: keyspace(1, 1, &pinned), shardID: 7}
	_, err := s.Status(context.Background(), &pb.StatusRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestMaintenanceServer_Status_ShardStateError(t *testing.T) {
	var pinned []int64
	admin := statusNode()
	admin.getShardStateFn = func(_ context.Context, _ uint64) (*service.ShardStateResponse, error) {
		return nil, errors.New("shard stopping")
	}
	s := &maintenanceServer{mvccSvc: keyspace(1, 1, &pinned), adminSvc: admin, shardID: 7}
	_, err := s.Status(context.Background(), &pb.StatusRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestMaintenanceServer_Status_NilMVCCSvc(t *testing.T) {
	s := &maintenanceServer{adminSvc: statusNode(), shardID: 7}
	_, err := s.Status(context.Background(), &pb.StatusRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestMaintenanceServer_Status_RangeError(t *testing.T) {
	mvcc := &mockMVCCKVServicer{
		rangeFn: func(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			return nil, 0, 0, errors.New("storage error")
		},
	}
	s := &maintenanceServer{mvccSvc: mvcc, adminSvc: statusNode(), shardID: 7}
	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err == nil {
		t.Fatalf("Status with a failing read returned %v, want an error", resp)
	}
}

func TestMaintenanceServer_Defragment_Success(t *testing.T) {
	s := &maintenanceServer{
		clusterID: 10,
		memberID:  20,
	}

	resp, err := s.Defragment(context.Background(), &pb.DefragmentRequest{})
	if err != nil {
		t.Fatalf("Defragment returned unexpected error: %v", err)
	}
	if resp == nil {
		t.Fatal("Defragment returned nil response")
	}
	if resp.Header == nil {
		t.Fatal("Defragment response header is nil")
	}
	if resp.Header.ClusterId != 10 {
		t.Errorf("Header.ClusterId = %d, want 10", resp.Header.ClusterId)
	}
	if resp.Header.MemberId != 20 {
		t.Errorf("Header.MemberId = %d, want 20", resp.Header.MemberId)
	}
}

func TestMaintenanceServer_Defragment_NilRequest(t *testing.T) {
	s := &maintenanceServer{
		clusterID: 10,
		memberID:  20,
	}

	resp, err := s.Defragment(context.Background(), nil)
	if err != nil {
		t.Fatalf("Defragment with nil request returned unexpected error: %v", err)
	}
	if resp == nil {
		t.Fatal("Defragment returned nil response")
	}
}

func TestMaintenanceServer_Alarm_ReturnsEmpty(t *testing.T) {
	s := &maintenanceServer{
		clusterID: 10,
		memberID:  20,
	}

	resp, err := s.Alarm(context.Background(), &pb.AlarmRequest{})
	if err != nil {
		t.Fatalf("Alarm returned unexpected error: %v", err)
	}
	if resp == nil {
		t.Fatal("Alarm returned nil response")
	}
	if len(resp.Alarms) != 0 {
		t.Errorf("len(Alarms) = %d, want 0", len(resp.Alarms))
	}
	if resp.Header == nil {
		t.Fatal("Alarm response header is nil")
	}
	if resp.Header.ClusterId != 10 {
		t.Errorf("Header.ClusterId = %d, want 10", resp.Header.ClusterId)
	}
}

func TestMaintenanceServer_Alarm_NilRequest(t *testing.T) {
	s := &maintenanceServer{
		clusterID: 10,
		memberID:  20,
	}

	resp, err := s.Alarm(context.Background(), nil)
	if err != nil {
		t.Fatalf("Alarm with nil request returned unexpected error: %v", err)
	}
	if resp == nil {
		t.Fatal("Alarm returned nil response")
	}
}

func TestMaintenanceServer_UnimplementedMethods(t *testing.T) {
	tests := []struct {
		name string
		call func(s *maintenanceServer) error
	}{
		{
			name: "Hash",
			call: func(s *maintenanceServer) error {
				_, err := s.Hash(context.Background(), &pb.HashRequest{})
				return err
			},
		},
		{
			name: "HashKV",
			call: func(s *maintenanceServer) error {
				_, err := s.HashKV(context.Background(), &pb.HashKVRequest{})
				return err
			},
		},
		{
			name: "Snapshot",
			call: func(s *maintenanceServer) error {
				return s.Snapshot(&pb.SnapshotRequest{}, nil)
			},
		},
		{
			name: "MoveLeader",
			call: func(s *maintenanceServer) error {
				_, err := s.MoveLeader(context.Background(), &pb.MoveLeaderRequest{})
				return err
			},
		},
		{
			name: "Downgrade",
			call: func(s *maintenanceServer) error {
				_, err := s.Downgrade(context.Background(), &pb.DowngradeRequest{})
				return err
			},
		},
	}

	s := &maintenanceServer{}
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

func TestMaintenanceServer_UnimplementedMethods_NilRequests(t *testing.T) {
	tests := []struct {
		name string
		call func(s *maintenanceServer) error
	}{
		{
			name: "Hash_nil",
			call: func(s *maintenanceServer) error {
				_, err := s.Hash(context.Background(), nil)
				return err
			},
		},
		{
			name: "HashKV_nil",
			call: func(s *maintenanceServer) error {
				_, err := s.HashKV(context.Background(), nil)
				return err
			},
		},
		{
			name: "Snapshot_nil",
			call: func(s *maintenanceServer) error {
				return s.Snapshot(nil, nil)
			},
		},
		{
			name: "MoveLeader_nil",
			call: func(s *maintenanceServer) error {
				_, err := s.MoveLeader(context.Background(), nil)
				return err
			},
		},
		{
			name: "Downgrade_nil",
			call: func(s *maintenanceServer) error {
				_, err := s.Downgrade(context.Background(), nil)
				return err
			},
		},
	}

	s := &maintenanceServer{}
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
