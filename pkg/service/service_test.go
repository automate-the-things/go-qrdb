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

package service

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/raftadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// mockHost implements the Host interface for unit testing. Each method
// delegates to a configurable function field, allowing per-test behavior
// without rebuilding the mock.
type mockHost struct {
	// memberships, membershipErr and nodeIdentity model the committed
	// memberships and transport identity member-identity resolution reads;
	// addedIdentities records every identity an add committed.
	memberships             map[uint64]*quicraft.Membership
	membershipErr           error
	nodeIdentity            string
	addedIdentities         []string
	addedReplicaIDs         []uint64
	addedObserverIdentities []string
	addedObserverReplicaIDs []uint64

	idFn                    func() string
	raftAddressFn           func() string
	shardCountFn            func() int
	getNodeHostInfoFn       func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo
	healthCheckFn           func() *quicraft.HealthStatus
	drainFn                 func() error
	isDrainingFn            func() bool
	syncProposeFn           func(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error)
	syncReadFn              func(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
	requestAddNodeFn        func(ctx context.Context, shardID, replicaID uint64, addr string) (*quicraft.RequestState, error)
	requestAddObserverFn    func(ctx context.Context, shardID, replicaID uint64, addr string) (*quicraft.RequestState, error)
	requestRemoveNodeFn     func(ctx context.Context, shardID, replicaID uint64) (*quicraft.RequestState, error)
	requestSnapshotFn       func(ctx context.Context, shardID uint64) (*quicraft.RequestState, error)
	requestLeaderTransferFn func(ctx context.Context, shardID, targetReplicaID uint64) error
	proposeWithModeFn       func(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error)
	staleReadFn             func(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
	readWithConsistencyFn   func(ctx context.Context, shardID uint64, query interface{}, opts consistency.ReadOptions) (interface{}, error)
	followerReadFn          func(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
	getLeaderIDFn           func(shardID uint64) (uint64, bool, error)
	getShardRaftStateFn     func(shardID uint64) (uint64, uint64, error)
	startShardFn            func(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error
	stopShardFn             func(shardID uint64) error
	closeFn                 func() error
}

// mockHost is a whole node host: the data host and the Raft-admin host.
var (
	_ Host           = (*mockHost)(nil)
	_ raftadmin.Host = (*mockHost)(nil)
)

func (m *mockHost) ID() string {
	if m.idFn != nil {
		return m.idFn()
	}
	return "test-host-id"
}

func (m *mockHost) RaftAddress() string {
	if m.raftAddressFn != nil {
		return m.raftAddressFn()
	}
	return "127.0.0.1:9100"
}

func (m *mockHost) ShardCount() int {
	if m.shardCountFn != nil {
		return m.shardCountFn()
	}
	return 1
}

func (m *mockHost) NodeHostInfo(opt quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	if m.getNodeHostInfoFn != nil {
		return m.getNodeHostInfoFn(opt)
	}
	return &quicraft.NodeHostInfo{}
}

func (m *mockHost) HealthCheck() *quicraft.HealthStatus {
	if m.healthCheckFn != nil {
		return m.healthCheckFn()
	}
	return &quicraft.HealthStatus{Status: "ok"}
}

func (m *mockHost) Drain() error {
	if m.drainFn != nil {
		return m.drainFn()
	}
	return nil
}

func (m *mockHost) IsDraining() bool {
	if m.isDrainingFn != nil {
		return m.isDrainingFn()
	}
	return false
}

func (m *mockHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	if m.syncProposeFn != nil {
		return m.syncProposeFn(ctx, shardID, cmd)
	}
	return sm.Result{}, nil
}

func (m *mockHost) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	if m.syncReadFn != nil {
		return m.syncReadFn(ctx, shardID, query)
	}
	return nil, nil
}

func (m *mockHost) RequestAddNodeWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, _ ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	m.addedIdentities = append(m.addedIdentities, identity)
	m.addedReplicaIDs = append(m.addedReplicaIDs, replicaID)
	if m.requestAddNodeFn != nil {
		return m.requestAddNodeFn(ctx, shardID, replicaID, addr)
	}
	return nil, nil
}

func (m *mockHost) RequestAddObserverWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, _ ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	m.addedObserverIdentities = append(m.addedObserverIdentities, identity)
	m.addedObserverReplicaIDs = append(m.addedObserverReplicaIDs, replicaID)
	if m.requestAddObserverFn != nil {
		return m.requestAddObserverFn(ctx, shardID, replicaID, addr)
	}
	return nil, nil
}

// SyncGetShardMembership answers from memberships, keyed by shard; a shard
// with no entry is an empty membership, as go-quicraft reports a shard that
// committed no members.
func (m *mockHost) SyncGetShardMembership(_ context.Context, shardID uint64) (*quicraft.Membership, error) {
	if m.membershipErr != nil {
		return nil, m.membershipErr
	}
	if mb, ok := m.memberships[shardID]; ok {
		return mb, nil
	}
	return &quicraft.Membership{Identities: map[uint64]string{}}, nil
}

// NodeIdentity returns nodeIdentity: "" models a transport-less host.
func (m *mockHost) NodeIdentity() string { return m.nodeIdentity }

func (m *mockHost) RequestRemoveNode(ctx context.Context, shardID, replicaID uint64, configChangeIndex uint64) (*quicraft.RequestState, error) {
	if m.requestRemoveNodeFn != nil {
		return m.requestRemoveNodeFn(ctx, shardID, replicaID)
	}
	return nil, nil
}

func (m *mockHost) RequestLeaderTransfer(ctx context.Context, shardID, targetReplicaID uint64) error {
	if m.requestLeaderTransferFn != nil {
		return m.requestLeaderTransferFn(ctx, shardID, targetReplicaID)
	}
	return nil
}

func (m *mockHost) RequestSnapshot(ctx context.Context, shardID uint64) (*quicraft.RequestState, error) {
	if m.requestSnapshotFn != nil {
		return m.requestSnapshotFn(ctx, shardID)
	}
	return nil, nil
}

func (m *mockHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	if m.proposeWithModeFn != nil {
		return m.proposeWithModeFn(ctx, shardID, cmd, mode)
	}
	return sm.Result{}, nil
}

func (m *mockHost) StaleRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	if m.staleReadFn != nil {
		return m.staleReadFn(ctx, shardID, query)
	}
	return nil, nil
}

func (m *mockHost) ReadWithConsistency(ctx context.Context, shardID uint64, query interface{}, opts consistency.ReadOptions) (interface{}, error) {
	if m.readWithConsistencyFn != nil {
		return m.readWithConsistencyFn(ctx, shardID, query, opts)
	}
	return nil, nil
}

func (m *mockHost) FollowerRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	if m.followerReadFn != nil {
		return m.followerReadFn(ctx, shardID, query)
	}
	return nil, nil
}

func (m *mockHost) LeaderID(shardID uint64) (uint64, bool, error) {
	if m.getLeaderIDFn != nil {
		return m.getLeaderIDFn(shardID)
	}
	// A settled shard knows its leader, as a real host's does between
	// elections; a test of an election in progress says so with
	// getLeaderIDFn.
	return 1, true, nil
}

func (m *mockHost) GetShardRaftState(shardID uint64) (uint64, uint64, error) {
	if m.getShardRaftStateFn != nil {
		return m.getShardRaftStateFn(shardID)
	}
	return 0, 0, nil
}

func (m *mockHost) StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
	if m.startShardFn != nil {
		return m.startShardFn(members, join, create, cfg)
	}
	return nil
}

func (m *mockHost) StopShard(shardID uint64) error {
	if m.stopShardFn != nil {
		return m.stopShardFn(shardID)
	}
	return nil
}

func (m *mockHost) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

// newCompletedRequestState creates a RequestState that has already been
// resolved with the given result. The caller can call Result() immediately
// without blocking. This uses reflect to access the unexported completedC
// channel, which is the standard Go pattern for constructing test fixtures
// from types with unexported fields.
func newCompletedRequestState(result quicraft.RequestResult) *quicraft.RequestState {
	pool := quicraft.NewRequestStatePool()
	rs := pool.Get().(*quicraft.RequestState)

	// Access the unexported completedC field via reflect + unsafe.
	v := reflect.ValueOf(rs).Elem()
	completedField := v.FieldByName("completedC")
	// Use unsafe to bypass the unexported field restriction.
	// #nosec G103 -- builds a completed quicraft.RequestState fixture through its unexported channel; the field is resolved by reflection just above.
	completedCPtr := unsafe.Pointer(completedField.UnsafeAddr())
	completedC := *(*chan quicraft.RequestResult)(completedCPtr)

	// Pre-fill the buffered channel so Result() returns immediately.
	completedC <- result
	return rs
}

// ---------------------------------------------------------------------------
// KVService tests
// ---------------------------------------------------------------------------

func TestKVService_Put_Success(t *testing.T) {
	var capturedShardID uint64
	var capturedCmd []byte

	host := &mockHost{
		syncProposeFn: func(_ context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
			capturedShardID = shardID
			capturedCmd = make([]byte, len(cmd))
			copy(capturedCmd, cmd)
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewKVService(host, 42)
	err := svc.Put(context.Background(), "hello", []byte("world"))
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	if capturedShardID != 42 {
		t.Fatalf("expected shardID 42, got %d", capturedShardID)
	}

	// Verify the command encodes correctly by round-tripping through EncodePut.
	expected, encErr := kv.EncodePut([]byte("hello"), []byte("world"))
	if encErr != nil {
		t.Fatalf("EncodePut error: %v", encErr)
	}
	if len(capturedCmd) != len(expected) {
		t.Fatalf("expected cmd length %d, got %d", len(expected), len(capturedCmd))
	}
	for i := range expected {
		if capturedCmd[i] != expected[i] {
			t.Fatalf("cmd mismatch at byte %d: expected %d, got %d", i, expected[i], capturedCmd[i])
		}
	}
}

func TestKVService_Put_NotLeaderError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       42,
				LeaderID:      3,
				LeaderAddress: "10.0.0.3:9100",
			}
		},
	}

	svc := NewKVService(host, 42)
	err := svc.Put(context.Background(), "key", []byte("val"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 42 {
		t.Fatalf("expected ShardID 42, got %d", nle.ShardID)
	}
	if nle.LeaderID != 3 {
		t.Fatalf("expected LeaderID 3, got %d", nle.LeaderID)
	}
	if nle.LeaderAddress != "10.0.0.3:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.3:9100, got %s", nle.LeaderAddress)
	}
}

func TestKVService_Put_GenericError(t *testing.T) {
	sentinel := errors.New("disk full")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewKVService(host, 1)
	err := svc.Put(context.Background(), "k", []byte("v"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", pe.Unwrap())
	}
}

func TestKVService_Get_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, shardID uint64, query interface{}) (interface{}, error) {
			if shardID != 7 {
				t.Fatalf("expected shardID 7, got %d", shardID)
			}
			key, ok := query.([]byte)
			if !ok {
				t.Fatalf("expected []byte query, got %T", query)
			}
			if string(key) != "mykey" {
				t.Fatalf("expected query mykey, got %s", string(key))
			}
			return []byte("myvalue"), nil
		},
	}

	svc := NewKVService(host, 7)
	val, err := svc.Get(context.Background(), "mykey")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if string(val) != "myvalue" {
		t.Fatalf("expected myvalue, got %s", string(val))
	}
}

func TestKVService_Get_KeyNotFoundError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &kv.KeyNotFoundError{Key: "missing"}
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.Get(context.Background(), "missing")
	if val != nil {
		t.Fatalf("expected nil value, got %v", val)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var knf *KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *KeyNotFoundError, got %T: %v", err, err)
	}
	if knf.Key != "missing" {
		t.Fatalf("expected key missing, got %s", knf.Key)
	}
}

func TestKVService_Get_NotLeaderError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{
				ShardID:       5,
				LeaderID:      10,
				LeaderAddress: "10.0.0.10:9100",
			}
		},
	}

	svc := NewKVService(host, 5)
	val, err := svc.Get(context.Background(), "key")
	if val != nil {
		t.Fatalf("expected nil value, got %v", val)
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 5 {
		t.Fatalf("expected ShardID 5, got %d", nle.ShardID)
	}
	if nle.LeaderID != 10 {
		t.Fatalf("expected LeaderID 10, got %d", nle.LeaderID)
	}
	if nle.LeaderAddress != "10.0.0.10:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.10:9100, got %s", nle.LeaderAddress)
	}
}

func TestKVService_Get_UnexpectedResultType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			// Return an int instead of []byte.
			return 12345, nil
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.Get(context.Background(), "key")
	if val != nil {
		t.Fatalf("expected nil value, got %v", val)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}

	var urt *unexpectedResultTypeError
	if !errors.As(re.Unwrap(), &urt) {
		t.Fatalf("expected *unexpectedResultTypeError wrapped, got %T: %v", re.Unwrap(), re.Unwrap())
	}
}

func TestKVService_Get_GenericReadError(t *testing.T) {
	sentinel := errors.New("read timeout")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, sentinel
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.Get(context.Background(), "key")
	if val != nil {
		t.Fatalf("expected nil value, got %v", val)
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
	if !errors.Is(re.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", re.Unwrap())
	}
}

func TestKVService_Delete_Success(t *testing.T) {
	var capturedCmd []byte
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			capturedCmd = make([]byte, len(cmd))
			copy(capturedCmd, cmd)
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewKVService(host, 1)
	err := svc.Delete(context.Background(), "delme")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	expected, encErr := kv.EncodeDelete([]byte("delme"))
	if encErr != nil {
		t.Fatalf("EncodeDelete error: %v", encErr)
	}
	if len(capturedCmd) != len(expected) {
		t.Fatalf("expected cmd length %d, got %d", len(expected), len(capturedCmd))
	}
	for i := range expected {
		if capturedCmd[i] != expected[i] {
			t.Fatalf("cmd mismatch at byte %d: expected %d, got %d", i, expected[i], capturedCmd[i])
		}
	}
}

func TestKVService_Delete_Error(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1}
		},
	}

	svc := NewKVService(host, 1)
	err := svc.Delete(context.Background(), "key")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestKVService_Delete_GenericError(t *testing.T) {
	sentinel := errors.New("busy")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewKVService(host, 1)
	err := svc.Delete(context.Background(), "key")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestKVService_List_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, shardID uint64, query interface{}) (interface{}, error) {
			lq, ok := query.(kv.ListQuery)
			if !ok {
				t.Fatalf("expected kv.ListQuery, got %T", query)
			}
			if lq.Prefix != "user:" {
				t.Fatalf("expected prefix user:, got %s", lq.Prefix)
			}
			return []string{"user:alice", "user:bob", "user:carol"}, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "user:")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(keys) != 3 {
		t.Fatalf("expected 3 keys, got %d", len(keys))
	}
	expected := []string{"user:alice", "user:bob", "user:carol"}
	for i, k := range keys {
		if k != expected[i] {
			t.Fatalf("key[%d]: expected %s, got %s", i, expected[i], k)
		}
	}
}

func TestKVService_List_EmptyPrefix(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			lq, ok := query.(kv.ListQuery)
			if !ok {
				t.Fatalf("expected kv.ListQuery, got %T", query)
			}
			if lq.Prefix != "" {
				t.Fatalf("expected empty prefix, got %s", lq.Prefix)
			}
			return []string{"a", "b"}, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(keys))
	}
}

func TestKVService_List_Error(t *testing.T) {
	sentinel := errors.New("read timeout")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, sentinel
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "")
	if keys != nil {
		t.Fatalf("expected nil keys, got %v", keys)
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_List_UnexpectedResultType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			// Return []byte instead of []string.
			return []byte("wrong"), nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "")
	if keys != nil {
		t.Fatalf("expected nil keys, got %v", keys)
	}
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}

	var urt *unexpectedResultTypeError
	if !errors.As(re.Unwrap(), &urt) {
		t.Fatalf("expected *unexpectedResultTypeError wrapped, got %T", re.Unwrap())
	}
}

func TestKVService_List_NotLeaderError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 5, LeaderAddress: "10.0.0.5:9100"}
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "prefix")
	if keys != nil {
		t.Fatalf("expected nil keys, got %v", keys)
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.LeaderID != 5 {
		t.Fatalf("expected LeaderID 5, got %d", nle.LeaderID)
	}
}

// ---------------------------------------------------------------------------
// AdminService tests
// ---------------------------------------------------------------------------

func TestAdminService_Health_OK_LeaderTrue(t *testing.T) {
	host := &mockHost{
		healthCheckFn: func() *quicraft.HealthStatus {
			return &quicraft.HealthStatus{
				Status: "ok",
				Shards: []quicraft.ShardInfo{
					{ShardID: 1, IsLeader: true},
					{ShardID: 2, IsLeader: false},
				},
			}
		},
	}

	svc := NewAdminService(host)
	hs, err := svc.Health(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if hs.Status != "ok" {
		t.Fatalf("expected status ok, got %s", hs.Status)
	}
	if !hs.Leader {
		t.Fatal("expected Leader=true")
	}
}

func TestAdminService_Health_OK_LeaderFalse(t *testing.T) {
	host := &mockHost{
		healthCheckFn: func() *quicraft.HealthStatus {
			return &quicraft.HealthStatus{
				Status: "ok",
				Shards: []quicraft.ShardInfo{
					{ShardID: 1, IsLeader: false},
					{ShardID: 2, IsLeader: false},
				},
			}
		},
	}

	svc := NewAdminService(host)
	hs, err := svc.Health(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if hs.Status != "ok" {
		t.Fatalf("expected status ok, got %s", hs.Status)
	}
	if hs.Leader {
		t.Fatal("expected Leader=false")
	}
}

func TestAdminService_Health_NoShards(t *testing.T) {
	host := &mockHost{
		healthCheckFn: func() *quicraft.HealthStatus {
			return &quicraft.HealthStatus{
				Status: "degraded",
				Shards: nil,
			}
		},
	}

	svc := NewAdminService(host)
	hs, err := svc.Health(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if hs.Status != "degraded" {
		t.Fatalf("expected status degraded, got %s", hs.Status)
	}
	if hs.Leader {
		t.Fatal("expected Leader=false with no shards")
	}
}

func TestAdminService_Status_Success(t *testing.T) {
	host := &mockHost{
		idFn: func() string { return "node-abc" },
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				RaftAddress: "10.0.0.1:9100",
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, ReplicaID: 1, IsLeader: true, LeaderID: 1},
					{ShardID: 2, ReplicaID: 2, IsLeader: false},
				},
			}
		},
		shardCountFn: func() int { return 2 },
		isDrainingFn: func() bool { return false },
	}

	svc := NewAdminService(host)
	si, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if si.NodeID != "node-abc" {
		t.Fatalf("expected NodeID node-abc, got %s", si.NodeID)
	}
	if si.RaftAddress != "10.0.0.1:9100" {
		t.Fatalf("expected RaftAddress 10.0.0.1:9100, got %s", si.RaftAddress)
	}
	if !si.IsLeader {
		t.Fatal("expected IsLeader=true")
	}
	if si.LeaderID != 1 {
		t.Fatalf("expected LeaderID 1, got %d", si.LeaderID)
	}
	if si.ShardCount != 2 {
		t.Fatalf("expected ShardCount 2, got %d", si.ShardCount)
	}
	if si.IsDraining {
		t.Fatal("expected IsDraining=false")
	}
	if len(si.Shards) != 2 {
		t.Fatalf("expected 2 shards, got %d", len(si.Shards))
	}
}

func TestAdminService_Status_NotLeader(t *testing.T) {
	host := &mockHost{
		idFn: func() string { return "node-xyz" },
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				RaftAddress: "10.0.0.2:9100",
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 1, ReplicaID: 2, IsLeader: false, LeaderID: 1},
				},
			}
		},
		shardCountFn: func() int { return 1 },
		isDrainingFn: func() bool { return true },
	}

	svc := NewAdminService(host)
	si, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if si.IsLeader {
		t.Fatal("expected IsLeader=false")
	}
	if si.LeaderID != 1 {
		t.Fatalf("expected the follower to name leader 1, got %d", si.LeaderID)
	}
	if !si.IsDraining {
		t.Fatal("expected IsDraining=true")
	}
}

func TestAdminService_Status_LeaderIDFromPrimaryShard(t *testing.T) {
	host := &mockHost{
		idFn: func() string { return "node-xyz" },
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{ShardID: 5, ReplicaID: 2, LeaderID: 7},
					{ShardID: 2, ReplicaID: 2, LeaderID: 3},
				},
			}
		},
		shardCountFn: func() int { return 2 },
		isDrainingFn: func() bool { return false },
	}

	svc := NewAdminService(host)
	si, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if si.IsLeader {
		t.Fatal("expected IsLeader=false")
	}
	if si.LeaderID != 3 {
		t.Fatalf("expected the leader of the lowest shard (3), got %d", si.LeaderID)
	}
}

func TestAdminService_Peers_Success(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{
						ShardID:  1,
						LeaderID: 1,
						Nodes: map[uint64]string{
							1: "10.0.0.1:9100",
							2: "10.0.0.2:9100",
							3: "10.0.0.3:9100",
						},
					},
					{
						ShardID:  2,
						LeaderID: 2,
						Nodes: map[uint64]string{
							1: "10.0.0.1:9100",
							2: "10.0.0.2:9100",
						},
					},
				},
			}
		},
	}

	svc := NewAdminService(host)
	pi, err := svc.Peers(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(pi.Shards) != 2 {
		t.Fatalf("expected 2 shards, got %d", len(pi.Shards))
	}

	// Verify shard 1 peers.
	shard1 := pi.Shards[0]
	if shard1.ShardID != 1 {
		t.Fatalf("expected ShardID 1, got %d", shard1.ShardID)
	}
	if shard1.LeaderID != 1 {
		t.Fatalf("expected LeaderID 1, got %d", shard1.LeaderID)
	}
	if len(shard1.Peers) != 3 {
		t.Fatalf("expected 3 peers in shard 1, got %d", len(shard1.Peers))
	}

	// Verify that exactly one peer is marked as leader in shard 1.
	leaderCount := 0
	for _, p := range shard1.Peers {
		if p.IsLeader {
			leaderCount++
			if p.ReplicaID != 1 {
				t.Fatalf("expected leader to be replica 1, got %d", p.ReplicaID)
			}
		}
	}
	if leaderCount != 1 {
		t.Fatalf("expected exactly 1 leader in shard 1, got %d", leaderCount)
	}

	// Verify shard 2 peers.
	shard2 := pi.Shards[1]
	if shard2.ShardID != 2 {
		t.Fatalf("expected ShardID 2, got %d", shard2.ShardID)
	}
	if len(shard2.Peers) != 2 {
		t.Fatalf("expected 2 peers in shard 2, got %d", len(shard2.Peers))
	}
}

func TestAdminService_Peers_EmptyShards(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: nil,
			}
		},
	}

	svc := NewAdminService(host)
	pi, err := svc.Peers(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(pi.Shards) != 0 {
		t.Fatalf("expected 0 shards, got %d", len(pi.Shards))
	}
}

func TestAdminService_AddMember_Success(t *testing.T) {
	host := &mockHost{
		requestAddNodeFn: func(_ context.Context, shardID, replicaID uint64, addr string) (*quicraft.RequestState, error) {
			if shardID != 1 {
				t.Fatalf("expected shardID 1, got %d", shardID)
			}
			if replicaID != 4 {
				t.Fatalf("expected replicaID 4, got %d", replicaID)
			}
			if addr != "10.0.0.4:9100" {
				t.Fatalf("expected addr 10.0.0.4:9100, got %s", addr)
			}
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{4, "10.0.0.4:9100", testIdentity(4)})
	err := svc.AddMember(context.Background(), 1, 4, "10.0.0.4:9100", testIdentity(4))
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestAdminService_AddMember_RequestError(t *testing.T) {
	sentinel := errors.New("shard not found")
	host := &mockHost{
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return nil, sentinel
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{4, "10.0.0.4:9100", testIdentity(4)})
	err := svc.AddMember(context.Background(), 1, 4, "10.0.0.4:9100", testIdentity(4))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if me.Op != "add" {
		t.Fatalf("expected op add, got %s", me.Op)
	}
	if !errors.Is(me.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", me.Unwrap())
	}
}

func TestAdminService_AddMember_ResultError(t *testing.T) {
	resultErr := errors.New("config change rejected")
	host := &mockHost{
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{Err: resultErr}), nil
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{4, "10.0.0.4:9100", testIdentity(4)})
	err := svc.AddMember(context.Background(), 1, 4, "10.0.0.4:9100", testIdentity(4))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if me.Op != "add" {
		t.Fatalf("expected op add, got %s", me.Op)
	}
	if !errors.Is(me.Unwrap(), resultErr) {
		t.Fatalf("expected underlying result error, got %v", me.Unwrap())
	}
}

func TestAdminService_RemoveMember_Success(t *testing.T) {
	host := &mockHost{
		requestRemoveNodeFn: func(_ context.Context, shardID, replicaID uint64) (*quicraft.RequestState, error) {
			if shardID != 1 {
				t.Fatalf("expected shardID 1, got %d", shardID)
			}
			if replicaID != 3 {
				t.Fatalf("expected replicaID 3, got %d", replicaID)
			}
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}

	svc := NewAdminService(host)
	err := svc.RemoveMember(context.Background(), 1, 3)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestAdminService_RemoveMember_RequestError(t *testing.T) {
	sentinel := errors.New("not leader")
	host := &mockHost{
		requestRemoveNodeFn: func(_ context.Context, _, _ uint64) (*quicraft.RequestState, error) {
			return nil, sentinel
		},
	}

	svc := NewAdminService(host)
	err := svc.RemoveMember(context.Background(), 1, 3)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if me.Op != "remove" {
		t.Fatalf("expected op remove, got %s", me.Op)
	}
}

func TestAdminService_RemoveMember_ResultError(t *testing.T) {
	resultErr := errors.New("membership change in progress")
	host := &mockHost{
		requestRemoveNodeFn: func(_ context.Context, _, _ uint64) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{Err: resultErr}), nil
		},
	}

	svc := NewAdminService(host)
	err := svc.RemoveMember(context.Background(), 1, 3)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if !errors.Is(me.Unwrap(), resultErr) {
		t.Fatalf("expected underlying result error, got %v", me.Unwrap())
	}
}

// promoteMember type-asserts svc's MemberPromoter capability, which
// NewAdminService's AdminServicer return type does not expose directly, and
// calls it -- mirroring how every transport binding reaches PromoteMember.
func promoteMember(t *testing.T, svc AdminServicer, shardID, replicaID uint64) error {
	t.Helper()
	promoter, ok := svc.(MemberPromoter)
	if !ok {
		t.Fatalf("expected %T to implement MemberPromoter", svc)
	}
	return promoter.PromoteMember(context.Background(), shardID, replicaID)
}

func TestAdminService_PromoteMember_Success(t *testing.T) {
	host := &mockHost{
		memberships: map[uint64]*quicraft.Membership{
			1: {
				Observers:  map[uint64]string{3: "127.0.0.1:5000"},
				Identities: map[uint64]string{3: "spki:abc"},
			},
		},
		requestAddNodeFn: func(_ context.Context, shardID, replicaID uint64, addr string) (*quicraft.RequestState, error) {
			if shardID != 1 {
				t.Fatalf("expected shardID 1, got %d", shardID)
			}
			if replicaID != 3 {
				t.Fatalf("expected replicaID 3, got %d", replicaID)
			}
			if addr != "127.0.0.1:5000" {
				t.Fatalf("expected committed address, got %s", addr)
			}
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{3, "127.0.0.1:5000", "spki:abc"})
	if err := promoteMember(t, svc, 1, 3); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(host.addedIdentities) != 1 || host.addedIdentities[0] != "spki:abc" {
		t.Fatalf("expected the observer's committed identity to be reused, got %v", host.addedIdentities)
	}
}

// With a join-attestation gate set, an observer becomes a voter only with a
// fresh attestation bound to its own committed identity and Raft address:
// the plain path, a missing attestation and one made for another identity
// or address are refused and propose nothing; a valid one promotes.
func TestAdminService_PromoteMember_GatedNeedsAttestation(t *testing.T) {
	const (
		observerAddr = "127.0.0.1:5000"
		observerID   = "spki:abc"
	)
	proposed := 0
	host := &mockHost{
		memberships: map[uint64]*quicraft.Membership{
			1: {
				Observers:  map[uint64]string{3: observerAddr},
				Identities: map[uint64]string{3: observerID},
			},
		},
		requestAddNodeFn: func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
			proposed++
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
		getNodeHostInfoFn: localReplicaInfo(1, 1),
		// A known leader is reported in a real Raft term: term 0 is refused.
		getShardRaftStateFn: func(uint64) (uint64, uint64, error) { return 0, 1, nil },
	}
	gate := mustJoinGate(t, cluster.JoinAttestationConfig{
		Verifier: cluster.JoinAttestationVerifierFunc(func(_ context.Context, _ uint64, att cluster.JoinAttestation) (auth.VerifiedAttestation, error) {
			if string(att.Evidence) != "quote:"+string(att.Nonce) {
				return auth.VerifiedAttestation{}, errors.New("evidence does not cover the nonce")
			}
			return auth.VerifiedAttestation{Level: auth.AttestationLevelHardware}, nil
		}),
	})
	svc := withSystemNodes(t, NewAdminService(host, WithJoinAttestation(gate)), systemNodeRecord{3, observerAddr, observerID})
	ctx := context.Background()
	attest := func(identity, addr string) *cluster.JoinAttestation {
		t.Helper()
		nonce, err := svc.IssueJoinNonce(1, 3)
		if err != nil {
			t.Fatalf("IssueJoinNonce: %v", err)
		}
		return &cluster.JoinAttestation{
			ReplicaID: 3, Identity: identity, RaftAddr: addr,
			Nonce: nonce, IssuedAt: time.Now(), Evidence: []byte("quote:" + string(nonce)),
		}
	}

	requireJoinReason(t, svc.PromoteMember(ctx, 1, 3), cluster.JoinAttestationMissing)
	requireJoinReason(t, svc.PromoteMemberAttested(ctx, 1, 3, nil), cluster.JoinAttestationMissing)
	requireJoinReason(t, svc.PromoteMemberAttested(ctx, 1, 3, attest("spki:other", observerAddr)), cluster.JoinAttestationIdentityMismatch)
	requireJoinReason(t, svc.PromoteMemberAttested(ctx, 1, 3, attest(observerID, "127.0.0.1:5999")), cluster.JoinAttestationIdentityMismatch)
	if proposed != 0 {
		t.Fatalf("a refused promotion proposed %d config change(s)", proposed)
	}

	if err := svc.PromoteMemberAttested(ctx, 1, 3, attest(observerID, observerAddr)); err != nil {
		t.Fatalf("PromoteMemberAttested(valid) = %v", err)
	}
	if proposed != 1 || len(host.addedIdentities) != 1 || host.addedIdentities[0] != observerID {
		t.Fatalf("valid promotion proposed %d change(s) with identities %v; want one with %q", proposed, host.addedIdentities, observerID)
	}
}

// gatedPromoteFixture is a mock host whose shard 1 holds observer 3, an
// AdminService gated with a verifier that runs onVerify and admits evidence
// covering the nonce, a clock the test moves, and a count of proposals.
// localReplicaInfo is a mockHost getNodeHostInfoFn that reports replicaID as
// this host's replica of shardID.
func localReplicaInfo(shardID, replicaID uint64) func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
	return func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
		return &quicraft.NodeHostInfo{ShardInfoList: []quicraft.ShardInfo{{ShardID: shardID, ReplicaID: replicaID}}}
	}
}

type gatedPromoteFixture struct {
	host     *mockHost
	svc      *AdminService
	now      time.Time
	onVerify func()
	proposed int
}

const (
	gatedObserverAddr = "127.0.0.1:5000"
	gatedObserverID   = "spki:abc"
)

func newGatedPromoteFixture(t *testing.T) *gatedPromoteFixture {
	t.Helper()
	f := &gatedPromoteFixture{now: time.Unix(1_800_000_000, 0)}
	f.host = &mockHost{
		memberships: map[uint64]*quicraft.Membership{
			1: {Observers: map[uint64]string{3: gatedObserverAddr}, Identities: map[uint64]string{3: gatedObserverID}},
		},
		requestAddNodeFn: func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
			f.proposed++
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
		// The mock's default leader is replica 1: this host's replica.
		getNodeHostInfoFn: localReplicaInfo(1, 1),
		// A known leader is reported in a real Raft term: term 0 is refused.
		getShardRaftStateFn: func(uint64) (uint64, uint64, error) { return 0, 1, nil },
	}
	gate := mustJoinGate(t, cluster.JoinAttestationConfig{
		Now: func() time.Time { return f.now },
		Verifier: cluster.JoinAttestationVerifierFunc(func(_ context.Context, _ uint64, att cluster.JoinAttestation) (auth.VerifiedAttestation, error) {
			if f.onVerify != nil {
				f.onVerify()
			}
			if string(att.Evidence) != "quote:"+string(att.Nonce) {
				return auth.VerifiedAttestation{}, errors.New("evidence does not cover the nonce")
			}
			return auth.VerifiedAttestation{Level: auth.AttestationLevelHardware}, nil
		}),
	})
	f.svc = withSystemNodes(t, NewAdminService(f.host, WithJoinAttestation(gate)), systemNodeRecord{3, gatedObserverAddr, gatedObserverID})
	return f
}

// TestAdminService_StartShard_GatedMultiVoterBootstrapIsRefused proves a
// gated AdminService refuses to bootstrap a group that names other voters,
// before the host starts anything, and still starts a one-member bootstrap
// and a join.
func TestAdminService_StartShard_GatedMultiVoterBootstrapIsRefused(t *testing.T) {
	var started []bool
	host := &mockHost{
		startShardFn: func(_ map[uint64]string, join bool, _ sm.CreateFunc, _ config.Config) error {
			started = append(started, join)
			return nil
		},
	}
	gate := mustJoinGate(t, cluster.JoinAttestationConfig{})
	svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc), WithJoinAttestation(gate))
	ctx := context.Background()

	err := svc.StartShard(ctx, &StartShardRequest{
		ShardID: 1, ReplicaID: 1,
		Members: map[uint64]string{1: "127.0.0.1:9100", 2: "127.0.0.1:9101", 3: "127.0.0.1:9102"},
	})
	requireJoinReason(t, err, cluster.JoinAttestationMissing)
	if len(started) != 0 {
		t.Fatalf("a refused bootstrap started the shard %d time(s)", len(started))
	}

	if err := svc.StartShard(ctx, &StartShardRequest{ShardID: 1, ReplicaID: 1, Members: map[uint64]string{1: "127.0.0.1:9100"}}); err != nil {
		t.Fatalf("StartShard(one-member bootstrap) = %v", err)
	}
	if err := svc.StartShard(ctx, &StartShardRequest{ShardID: 2, ReplicaID: 4, Join: true}); err != nil {
		t.Fatalf("StartShard(join) = %v", err)
	}
	if want := []bool{false, true}; !reflect.DeepEqual(started, want) {
		t.Fatalf("started (join flags) = %v; want %v", started, want)
	}
}

// TestPromoteMemberAttested_DeadlinePassedDuringLeadershipReadIsStale proves
// the admission's deadline is checked again after the leadership reads that
// precede a proposal: a clock that passes the deadline during the final
// lookup gets a stale refusal and no proposal.
func TestPromoteMemberAttested_DeadlinePassedDuringLeadershipReadIsStale(t *testing.T) {
	f := newGatedPromoteFixture(t)
	att := f.attest(t)
	lookups := 0
	local := localReplicaInfo(1, 1)
	f.host.getNodeHostInfoFn = func(opt quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
		lookups++
		// The first lookup admits the join; the second is the proposal's
		// leadership check, during which the deadline passes.
		if lookups == 2 {
			f.now = f.now.Add(cluster.DefaultJoinNonceTTL + cluster.DefaultJoinAttestationMaxAge)
		}
		return local(opt)
	}
	requireJoinReason(t, f.svc.PromoteMemberAttested(context.Background(), 1, 3, att), cluster.JoinAttestationStale)
	if lookups != 2 {
		t.Fatalf("NodeHostInfo looked up %d time(s); want 2", lookups)
	}
	if f.proposed != 0 {
		t.Fatalf("a promotion whose deadline passed during the leadership read proposed %d change(s)", f.proposed)
	}
}

// TestAdminService_JoinLeadershipInTermZeroIsUnavailable proves a known
// leader reported in term 0 (a host that exposes no term) is refused as
// unavailable, for issuance and admission, and nothing is proposed.
func TestAdminService_JoinLeadershipInTermZeroIsUnavailable(t *testing.T) {
	f := newGatedPromoteFixture(t)
	att := f.attest(t)
	f.host.getShardRaftStateFn = func(uint64) (uint64, uint64, error) { return 0, 0, nil }

	_, err := f.svc.IssueJoinNonce(1, 4)
	requireJoinReason(t, err, cluster.JoinAttestationUnavailable)
	requireJoinReason(t, f.svc.PromoteMemberAttested(context.Background(), 1, 3, att), cluster.JoinAttestationUnavailable)
	if f.proposed != 0 {
		t.Fatalf("a join under term 0 proposed %d change(s)", f.proposed)
	}
}

func (f *gatedPromoteFixture) attest(t *testing.T) *cluster.JoinAttestation {
	t.Helper()
	nonce, err := f.svc.IssueJoinNonce(1, 3)
	if err != nil {
		t.Fatalf("IssueJoinNonce: %v", err)
	}
	return &cluster.JoinAttestation{
		ReplicaID: 3, Identity: gatedObserverID, RaftAddr: gatedObserverAddr,
		Nonce: nonce, IssuedAt: f.now, Evidence: []byte("quote:" + string(nonce)),
	}
}

// A join nonce is bound to the leader and Raft term that issued it: redeemed
// after the leader changes, or after a new term under the same leader, it is
// refused as leadership-changed and nothing is proposed; under the leadership
// that issued it, it promotes.
func TestAdminService_JoinNonceBoundToLeaderAndTerm(t *testing.T) {
	f := newGatedPromoteFixture(t)
	ctx := context.Background()
	leader, term := uint64(1), uint64(7)
	f.host.getLeaderIDFn = func(uint64) (uint64, bool, error) { return leader, true, nil }
	f.host.getShardRaftStateFn = func(uint64) (uint64, uint64, error) { return 0, term, nil }

	att := f.attest(t)
	leader = 2
	// Leadership moved off this host: the join is refused here, and the new
	// leader holds no nonce this one issued.
	var nle *NotLeaderError
	if err := f.svc.PromoteMemberAttested(ctx, 1, 3, att); !errors.As(err, &nle) || nle.LeaderID != 2 {
		t.Fatalf("PromoteMemberAttested after the leader moved to replica 2 = %v; want *NotLeaderError naming 2", err)
	}

	// The same nonce, back on its leader but in a new term.
	leader = 1
	term = 8
	requireJoinReason(t, f.svc.PromoteMemberAttested(ctx, 1, 3, att), cluster.JoinAttestationLeadershipChanged)
	if f.proposed != 0 {
		t.Fatalf("a nonce from another leadership proposed %d config change(s)", f.proposed)
	}

	if err := f.svc.PromoteMemberAttested(ctx, 1, 3, f.attest(t)); err != nil {
		t.Fatalf("PromoteMemberAttested(same leadership) = %v", err)
	}
	if f.proposed != 1 {
		t.Fatalf("an admitted promotion proposed %d config change(s), want 1", f.proposed)
	}
}

// Only the leader issues a join nonce or admits a join: a follower, a host
// that knows no leader, and a host whose leader or term changes between its
// two reads are refused, and no nonce is issued.
func TestAdminService_JoinLeadershipIsTheLocalLeaderOnly(t *testing.T) {
	f := newGatedPromoteFixture(t)
	ctx := context.Background()

	f.host.getLeaderIDFn = func(uint64) (uint64, bool, error) { return 2, true, nil }
	var nle *NotLeaderError
	if _, err := f.svc.IssueJoinNonce(1, 3); !errors.As(err, &nle) || nle.LeaderID != 2 {
		t.Fatalf("IssueJoinNonce on a follower = %v; want *NotLeaderError naming replica 2", err)
	}
	if _, err := f.svc.admitJoin(ctx, 1, 3, gatedObserverAddr, gatedObserverID, &cluster.JoinAttestation{}); !errors.As(err, &nle) {
		t.Fatalf("admitJoin on a follower = %v; want *NotLeaderError", err)
	}

	f.host.getLeaderIDFn = func(uint64) (uint64, bool, error) { return 0, false, nil }
	if _, err := f.svc.IssueJoinNonce(1, 3); !errors.As(err, &nle) || nle.LeaderID != 0 {
		t.Fatalf("IssueJoinNonce with no known leader = %v; want *NotLeaderError naming none", err)
	}
	f.host.getLeaderIDFn = func(uint64) (uint64, bool, error) { return 1, false, nil }
	if _, err := f.svc.IssueJoinNonce(1, 3); !errors.As(err, &nle) {
		t.Fatalf("IssueJoinNonce with a leader ID but none known = %v; want *NotLeaderError", err)
	}

	f.host.getLeaderIDFn = func(uint64) (uint64, bool, error) { return 1, true, nil }
	f.host.getNodeHostInfoFn = func(quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo { return &quicraft.NodeHostInfo{} }
	if _, err := f.svc.IssueJoinNonce(1, 3); !errors.As(err, &nle) {
		t.Fatalf("IssueJoinNonce on a host without the shard = %v; want *NotLeaderError", err)
	}
	f.host.getNodeHostInfoFn = localReplicaInfo(1, 1)

	term := uint64(7)
	f.host.getShardRaftStateFn = func(uint64) (uint64, uint64, error) {
		t := term
		term++
		return 0, t, nil
	}
	_, err := f.svc.IssueJoinNonce(1, 3)
	requireJoinReason(t, err, cluster.JoinAttestationLeadershipChanged)
	if _, err := f.svc.admitJoin(ctx, 1, 3, gatedObserverAddr, gatedObserverID, &cluster.JoinAttestation{}); err == nil {
		t.Fatal("admitJoin with the term moving between reads was admitted")
	} else {
		requireJoinReason(t, err, cluster.JoinAttestationLeadershipChanged)
	}

	f.host.getShardRaftStateFn = func(uint64) (uint64, uint64, error) { return 0, 7, nil }
	if _, err := f.svc.IssueJoinNonce(1, 3); err != nil {
		t.Fatalf("IssueJoinNonce on the settled local leader = %v", err)
	}
}

// An admitted join carries its deadline into the membership proposal: when
// the deadline passes between admission and proposal (here, a verifier that
// takes longer than the nonce lives), the proposal is refused as stale and
// nothing is proposed.
func TestAdminService_JoinAdmissionDeadlineRefusesLateProposal(t *testing.T) {
	f := newGatedPromoteFixture(t)
	att := f.attest(t)
	f.onVerify = func() { f.now = f.now.Add(cluster.DefaultJoinNonceTTL) }
	requireJoinReason(t, f.svc.PromoteMemberAttested(context.Background(), 1, 3, att), cluster.JoinAttestationStale)
	if f.proposed != 0 {
		t.Fatalf("an admission past its deadline proposed %d config change(s)", f.proposed)
	}
}

// An attested add's deadline bounds the proposal itself: a request whose
// context carries an expired admission proposes nothing.
func TestAdminService_RequestAddRefusesExpiredAdmission(t *testing.T) {
	f := newGatedPromoteFixture(t)
	ctx, err := f.svc.admitJoin(context.Background(), 1, 3, gatedObserverAddr, gatedObserverID, f.attest(t))
	if err != nil {
		t.Fatalf("admitJoin: %v", err)
	}
	f.now = f.now.Add(cluster.DefaultJoinNonceTTL)
	_, err = f.svc.requestAdd(ctx, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0)
	requireJoinReason(t, err, cluster.JoinAttestationStale)
	if f.proposed != 0 || len(f.host.addedReplicaIDs) != 0 {
		t.Fatalf("an expired admission proposed %d config change(s)", f.proposed)
	}
}

// An admitted join is bound to the leadership it was admitted under: when
// the term moves while the verifier runs, or the leader moves off this host
// before a later proposal of the join, nothing is proposed and the join is
// refused as leadership-changed.
func TestAdminService_JoinProposalBoundToAdmittedTerm(t *testing.T) {
	f := newGatedPromoteFixture(t)
	ctx := context.Background()
	leader, term := uint64(1), uint64(7)
	f.host.getLeaderIDFn = func(uint64) (uint64, bool, error) { return leader, true, nil }
	f.host.getShardRaftStateFn = func(uint64) (uint64, uint64, error) { return 0, term, nil }

	att := f.attest(t)
	f.onVerify = func() { term = 8 }
	requireJoinReason(t, f.svc.PromoteMemberAttested(ctx, 1, 3, att), cluster.JoinAttestationLeadershipChanged)
	if f.proposed != 0 {
		t.Fatalf("a join admitted in term 7 proposed %d config change(s) in term 8", f.proposed)
	}
	f.onVerify, term = nil, 7

	admitted, err := f.svc.admitJoin(ctx, 1, 3, gatedObserverAddr, gatedObserverID, f.attest(t))
	if err != nil {
		t.Fatalf("admitJoin: %v", err)
	}
	leader = 2
	_, err = f.svc.requestAdd(admitted, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0)
	requireJoinReason(t, err, cluster.JoinAttestationLeadershipChanged)
	var nle *NotLeaderError
	if !errors.As(err, &nle) || nle.LeaderID != 2 {
		t.Fatalf("requestAdd after the leader moved = %v; want it to name leader 2", err)
	}
	leader, term = 1, 9
	_, err = f.svc.requestAdd(admitted, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0)
	requireJoinReason(t, err, cluster.JoinAttestationLeadershipChanged)
	if f.proposed != 0 || len(f.host.addedReplicaIDs) != 0 {
		t.Fatalf("a join admitted in term 7 proposed %d config change(s) under another leadership", f.proposed)
	}

	term = 7
	if _, err := f.svc.requestAdd(admitted, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0); err != nil {
		t.Fatalf("requestAdd under the admitted leadership = %v", err)
	}
	if f.proposed != 1 {
		t.Fatalf("an admitted join proposed %d config change(s), want 1", f.proposed)
	}
}

// Each attested add's proposal context is released once its result has
// arrived, so completed adds on a long-lived caller context leave nothing
// registered on it; an add that is not an attested admission is proposed on
// the caller's context itself.
func TestAdminService_RequestAddReleasesProposalContext(t *testing.T) {
	f := newGatedPromoteFixture(t)
	f.host.memberships[1] = &quicraft.Membership{Identities: map[uint64]string{}}
	var proposed []context.Context
	prev := f.host.requestAddNodeFn
	f.host.requestAddNodeFn = func(ctx context.Context, shardID, replicaID uint64, addr string) (*quicraft.RequestState, error) {
		proposed = append(proposed, ctx)
		if prev != nil {
			return prev(ctx, shardID, replicaID, addr)
		}
		return nil, nil
	}
	caller, cancelCaller := context.WithCancel(context.Background())
	defer cancelCaller()

	const adds = 3
	for i := range adds {
		admitted, err := f.svc.admitJoin(caller, 1, 3, gatedObserverAddr, gatedObserverID, f.attest(t))
		if err != nil {
			t.Fatalf("admitJoin %d: %v", i, err)
		}
		if _, err := f.svc.requestAdd(admitted, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0); err != nil {
			t.Fatalf("requestAdd %d: %v", i, err)
		}
	}
	if len(proposed) != adds {
		t.Fatalf("proposed %d add(s), want %d", len(proposed), adds)
	}
	for i, pctx := range proposed {
		if pctx.Err() == nil {
			t.Fatalf("the proposal context of completed add %d is still live", i)
		}
	}
	if caller.Err() != nil {
		t.Fatal("releasing a proposal canceled the caller's context")
	}

	// Not an attested admission: proposed on the caller's own context.
	proposed = nil
	if _, err := f.svc.requestAdd(caller, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0); err != nil {
		t.Fatalf("requestAdd without admission: %v", err)
	}
	if len(proposed) != 1 || proposed[0] != caller {
		t.Fatalf("an add without admission was proposed on %v, want the caller's context", proposed)
	}
}

// An attested add whose wait ends with its outcome unknown is resolved by
// re-proposing it; once its admission's deadline passes no re-proposal can be
// made, so the resolution ends instead of retrying forever, and pending
// closes, freeing the proposal lock for the next bound add.
func TestAdminService_AmbiguousAttestedAddEndsOnExpiry(t *testing.T) {
	f := newGatedPromoteFixture(t)
	f.host.memberships[1] = &quicraft.Membership{Identities: map[uint64]string{}}
	ambiguousRS := newCompletedRequestState(quicraft.RequestResult{})
	f.host.requestAddNodeFn = func(context.Context, uint64, uint64, string) (*quicraft.RequestState, error) {
		f.proposed++
		// The deadline passes while the proposal's outcome is unknown.
		f.now = f.now.Add(cluster.DefaultJoinNonceTTL)
		return ambiguousRS, nil
	}
	f.svc.resultOf = func(rs *quicraft.RequestState) membershipResult {
		if rs == ambiguousRS {
			return ambiguousResult{c: make(chan quicraft.RequestResult)}
		}
		return rs
	}
	admitted, err := f.svc.admitJoin(context.Background(), 1, 3, gatedObserverAddr, gatedObserverID, f.attest(t))
	if err != nil {
		t.Fatalf("admitJoin: %v", err)
	}
	pending, err := f.svc.requestAdd(admitted, nil, 1, 3, gatedObserverAddr, gatedObserverID, 0)
	if !ambiguousAdd(err) || pending == nil {
		t.Fatalf("requestAdd = (%v, %v); want an ambiguous add still pending", pending, err)
	}
	select {
	case <-pending:
	case <-time.After(10 * time.Second):
		t.Fatal("the resolution of an ambiguous add past its admission's deadline never ended")
	}
	if f.proposed != 1 {
		t.Fatalf("an ambiguous add past its deadline was proposed %d time(s), want 1", f.proposed)
	}
}

// Without a gate PromoteMember is unchanged (see
// TestAdminService_PromoteMember_Success), and the attested promotion is
// refused as unavailable rather than performed unchecked.
func TestAdminService_PromoteMemberAttested_WithoutGateIsUnavailable(t *testing.T) {
	s := &AdminService{}
	requireJoinReason(t, s.PromoteMemberAttested(context.Background(), 1, 3, &cluster.JoinAttestation{}), cluster.JoinAttestationUnavailable)
}

func TestAdminService_PromoteMember_NotObserver(t *testing.T) {
	host := &mockHost{
		memberships: map[uint64]*quicraft.Membership{
			1: {Nodes: map[uint64]string{3: "127.0.0.1:5000"}},
		},
	}

	svc := NewAdminService(host)
	err := promoteMember(t, svc, 1, 3)

	var noe *MemberNotObserverError
	if !errors.As(err, &noe) {
		t.Fatalf("expected *MemberNotObserverError, got %T: %v", err, err)
	}
	if noe.ShardID != 1 || noe.ReplicaID != 3 {
		t.Fatalf("expected shard 1 replica 3, got %+v", noe)
	}
}

func TestAdminService_PromoteMember_AbsentReplicaRefused(t *testing.T) {
	host := &mockHost{}

	svc := NewAdminService(host)
	err := promoteMember(t, svc, 1, 3)

	var noe *MemberNotObserverError
	if !errors.As(err, &noe) {
		t.Fatalf("expected *MemberNotObserverError, got %T: %v", err, err)
	}
}

func TestAdminService_PromoteMember_MembershipReadError(t *testing.T) {
	sentinel := errors.New("membership unreadable")
	host := &mockHost{membershipErr: sentinel}

	svc := NewAdminService(host)
	err := promoteMember(t, svc, 1, 3)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if me.Op != "promote" {
		t.Fatalf("expected op promote, got %s", me.Op)
	}
}

func TestAdminService_PromoteMember_RequestError(t *testing.T) {
	sentinel := errors.New("not leader")
	host := &mockHost{
		memberships: map[uint64]*quicraft.Membership{
			1: {Observers: map[uint64]string{3: "127.0.0.1:5000"}, Identities: map[uint64]string{3: testIdentity(3)}},
		},
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return nil, sentinel
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{3, "127.0.0.1:5000", testIdentity(3)})
	err := promoteMember(t, svc, 1, 3)

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if me.Op != "promote" {
		t.Fatalf("expected op promote, got %s", me.Op)
	}
}

func TestAdminService_PromoteMember_ResultError(t *testing.T) {
	resultErr := errors.New("membership change in progress")
	host := &mockHost{
		memberships: map[uint64]*quicraft.Membership{
			1: {Observers: map[uint64]string{3: "127.0.0.1:5000"}, Identities: map[uint64]string{3: testIdentity(3)}},
		},
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{Err: resultErr}), nil
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{3, "127.0.0.1:5000", testIdentity(3)})
	err := promoteMember(t, svc, 1, 3)

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if !errors.Is(me.Unwrap(), resultErr) {
		t.Fatalf("expected underlying result error, got %v", me.Unwrap())
	}
}

// TestAdminService_AddObserverMember_Success confirms AddObserverMember
// adds through RequestAddObserverWithIdentity, never
// RequestAddNodeWithIdentity -- the whole point of the distinct verb is
// that the new replica comes up non-voting.
func TestAdminService_AddObserverMember_Success(t *testing.T) {
	host := &mockHost{
		requestAddObserverFn: func(_ context.Context, shardID, replicaID uint64, addr string) (*quicraft.RequestState, error) {
			if shardID != 1 {
				t.Fatalf("expected shardID 1, got %d", shardID)
			}
			if replicaID != 4 {
				t.Fatalf("expected replicaID 4, got %d", replicaID)
			}
			if addr != "10.0.0.4:9100" {
				t.Fatalf("expected addr 10.0.0.4:9100, got %s", addr)
			}
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}

	testSPKIIdentity := "spki:" + strings.Repeat("ab12cd34", 8)

	svc := NewAdminService(host)
	adder, ok := svc.(ObserverMemberAdder)
	if !ok {
		t.Fatalf("expected %T to implement ObserverMemberAdder", svc)
	}
	if err := adder.AddObserverMember(context.Background(), 1, 4, "10.0.0.4:9100", testSPKIIdentity); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(host.addedObserverIdentities) != 1 || host.addedObserverIdentities[0] != testSPKIIdentity {
		t.Fatalf("expected the observer identity to be committed, got %v", host.addedObserverIdentities)
	}
	if len(host.addedIdentities) != 0 {
		t.Fatalf("AddObserverMember must never go through RequestAddNodeWithIdentity, got %v", host.addedIdentities)
	}
}

func TestAdminService_AddObserverMember_ResultError(t *testing.T) {
	resultErr := errors.New("membership change in progress")
	host := &mockHost{
		requestAddObserverFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{Err: resultErr}), nil
		},
	}

	svc := NewAdminService(host)
	adder := svc.(ObserverMemberAdder)
	err := adder.AddObserverMember(context.Background(), 1, 4, "10.0.0.4:9100", "spki:"+strings.Repeat("ab12cd34", 8))

	var me *MembershipError
	if !errors.As(err, &me) {
		t.Fatalf("expected *MembershipError, got %T: %v", err, err)
	}
	if !errors.Is(me.Unwrap(), resultErr) {
		t.Fatalf("expected underlying result error, got %v", me.Unwrap())
	}
}

func TestAdminService_AddMember_NotLeaderError_RequestError(t *testing.T) {
	host := &mockHost{
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return nil, &quicraft.NotLeaderError{
				ShardID:       1,
				LeaderID:      2,
				LeaderAddress: "10.0.0.2:9100",
			}
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{4, "10.0.0.4:9100", testIdentity(4)})
	err := svc.AddMember(context.Background(), 1, 4, "10.0.0.4:9100", testIdentity(4))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 1 {
		t.Fatalf("expected ShardID 1, got %d", nle.ShardID)
	}
	if nle.LeaderID != 2 {
		t.Fatalf("expected LeaderID 2, got %d", nle.LeaderID)
	}
	if nle.LeaderAddress != "10.0.0.2:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.2:9100, got %s", nle.LeaderAddress)
	}

	var me *MembershipError
	if errors.As(err, &me) {
		t.Fatalf("expected NotLeaderError NOT to be wrapped as MembershipError, got %v", me)
	}
}

func TestAdminService_AddMember_NotLeaderError_ResultError(t *testing.T) {
	host := &mockHost{
		requestAddNodeFn: func(_ context.Context, _, _ uint64, _ string) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{
				Err: &quicraft.NotLeaderError{
					ShardID:       1,
					LeaderID:      2,
					LeaderAddress: "10.0.0.2:9100",
				},
			}), nil
		},
	}

	svc := withSystemNodes(t, NewAdminService(host), systemNodeRecord{4, "10.0.0.4:9100", testIdentity(4)})
	err := svc.AddMember(context.Background(), 1, 4, "10.0.0.4:9100", testIdentity(4))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.LeaderAddress != "10.0.0.2:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.2:9100, got %s", nle.LeaderAddress)
	}
}

func TestAdminService_RemoveMember_NotLeaderError_RequestError(t *testing.T) {
	host := &mockHost{
		requestRemoveNodeFn: func(_ context.Context, _, _ uint64) (*quicraft.RequestState, error) {
			return nil, &quicraft.NotLeaderError{
				ShardID:       1,
				LeaderID:      2,
				LeaderAddress: "10.0.0.2:9100",
			}
		},
	}

	svc := NewAdminService(host)
	err := svc.RemoveMember(context.Background(), 1, 3)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 1 {
		t.Fatalf("expected ShardID 1, got %d", nle.ShardID)
	}
	if nle.LeaderAddress != "10.0.0.2:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.2:9100, got %s", nle.LeaderAddress)
	}

	var me *MembershipError
	if errors.As(err, &me) {
		t.Fatalf("expected NotLeaderError NOT to be wrapped as MembershipError, got %v", me)
	}
}

func TestAdminService_RemoveMember_NotLeaderError_ResultError(t *testing.T) {
	host := &mockHost{
		requestRemoveNodeFn: func(_ context.Context, _, _ uint64) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{
				Err: &quicraft.NotLeaderError{
					ShardID:       1,
					LeaderID:      2,
					LeaderAddress: "10.0.0.2:9100",
				},
			}), nil
		},
	}

	svc := NewAdminService(host)
	err := svc.RemoveMember(context.Background(), 1, 3)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.LeaderAddress != "10.0.0.2:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.2:9100, got %s", nle.LeaderAddress)
	}
}

func TestAdminService_RequestSnapshot_Success(t *testing.T) {
	host := &mockHost{
		requestSnapshotFn: func(_ context.Context, shardID uint64) (*quicraft.RequestState, error) {
			if shardID != 5 {
				t.Fatalf("expected shardID 5, got %d", shardID)
			}
			return newCompletedRequestState(quicraft.RequestResult{}), nil
		},
	}

	svc := NewAdminService(host)
	err := svc.RequestSnapshot(context.Background(), 5)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestAdminService_RequestSnapshot_RequestError(t *testing.T) {
	sentinel := errors.New("snapshot in progress")
	host := &mockHost{
		requestSnapshotFn: func(_ context.Context, _ uint64) (*quicraft.RequestState, error) {
			return nil, sentinel
		},
	}

	svc := NewAdminService(host)
	err := svc.RequestSnapshot(context.Background(), 5)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var sre *SnapshotRequestError
	if !errors.As(err, &sre) {
		t.Fatalf("expected *SnapshotRequestError, got %T: %v", err, err)
	}
	if !errors.Is(sre.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", sre.Unwrap())
	}
}

func TestAdminService_RequestSnapshot_ResultError(t *testing.T) {
	resultErr := errors.New("snapshot rejected")
	host := &mockHost{
		requestSnapshotFn: func(_ context.Context, _ uint64) (*quicraft.RequestState, error) {
			return newCompletedRequestState(quicraft.RequestResult{Err: resultErr}), nil
		},
	}

	svc := NewAdminService(host)
	err := svc.RequestSnapshot(context.Background(), 5)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var sre *SnapshotRequestError
	if !errors.As(err, &sre) {
		t.Fatalf("expected *SnapshotRequestError, got %T: %v", err, err)
	}
	if !errors.Is(sre.Unwrap(), resultErr) {
		t.Fatalf("expected underlying result error, got %v", sre.Unwrap())
	}
}

func TestAdminService_Drain_Success(t *testing.T) {
	called := false
	host := &mockHost{
		drainFn: func() error {
			called = true
			return nil
		},
	}

	svc := NewAdminService(host)
	err := svc.Drain(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if !called {
		t.Fatal("expected Drain to be called on host")
	}
}

func TestAdminService_Drain_Error(t *testing.T) {
	sentinel := errors.New("already draining")
	host := &mockHost{
		drainFn: func() error {
			return sentinel
		},
	}

	svc := NewAdminService(host)
	err := svc.Drain(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var de *DrainError
	if !errors.As(err, &de) {
		t.Fatalf("expected *DrainError, got %T: %v", err, err)
	}
	if !errors.Is(de.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", de.Unwrap())
	}
}

// ---------------------------------------------------------------------------
// Error type tests
// ---------------------------------------------------------------------------

func TestKeyNotFoundError_Error(t *testing.T) {
	e := &KeyNotFoundError{Key: "test-key"}
	expected := "service: key not found: test-key"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}
}

func TestProposeError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("inner")
	e := &ProposeError{Err: inner}

	expected := "service: propose failed: inner"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}

	if e.Unwrap() != inner {
		t.Fatalf("expected Unwrap to return inner error")
	}

	if !errors.Is(e, inner) {
		t.Fatal("errors.Is should match inner error through Unwrap")
	}
}

func TestReadError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("timeout")
	e := &ReadError{Err: inner}

	expected := "service: read failed: timeout"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}

	if e.Unwrap() != inner {
		t.Fatalf("expected Unwrap to return inner error")
	}

	if !errors.Is(e, inner) {
		t.Fatal("errors.Is should match inner error through Unwrap")
	}
}

func TestNotLeaderError_Error_WithLeader(t *testing.T) {
	e := &NotLeaderError{
		ShardID:       1,
		LeaderID:      3,
		LeaderAddress: "10.0.0.3:9100",
	}
	msg := e.Error()
	if msg != "service: not leader for shard 1, leader is replica 3 at 10.0.0.3:9100" {
		t.Fatalf("unexpected error message: %s", msg)
	}
}

func TestNotLeaderError_Error_LeaderUnknown(t *testing.T) {
	e := &NotLeaderError{
		ShardID:  42,
		LeaderID: 0,
	}
	msg := e.Error()
	if msg != "service: not leader for shard 42, leader unknown" {
		t.Fatalf("unexpected error message: %s", msg)
	}
}

func TestMembershipError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("rejected")
	e := &MembershipError{Op: "add", Err: inner}

	expected := "service: membership add failed: rejected"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}

	if e.Unwrap() != inner {
		t.Fatalf("expected Unwrap to return inner error")
	}

	if !errors.Is(e, inner) {
		t.Fatal("errors.Is should match inner error through Unwrap")
	}
}

func TestMembershipError_RemoveOp(t *testing.T) {
	inner := errors.New("not found")
	e := &MembershipError{Op: "remove", Err: inner}

	expected := "service: membership remove failed: not found"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}
}

func TestSnapshotRequestError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("in progress")
	e := &SnapshotRequestError{Err: inner}

	expected := "service: snapshot request failed: in progress"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}

	if e.Unwrap() != inner {
		t.Fatalf("expected Unwrap to return inner error")
	}

	if !errors.Is(e, inner) {
		t.Fatal("errors.Is should match inner error through Unwrap")
	}
}

func TestDrainError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("already draining")
	e := &DrainError{Err: inner}

	expected := "service: drain failed: already draining"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}

	if e.Unwrap() != inner {
		t.Fatalf("expected Unwrap to return inner error")
	}

	if !errors.Is(e, inner) {
		t.Fatal("errors.Is should match inner error through Unwrap")
	}
}

func TestUnexpectedResultTypeError_Error(t *testing.T) {
	e := &unexpectedResultTypeError{}
	expected := "unexpected result type from state machine"
	if e.Error() != expected {
		t.Fatalf("expected %q, got %q", expected, e.Error())
	}
}

// ---------------------------------------------------------------------------
// Constructor tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Edge case tests
// ---------------------------------------------------------------------------

func TestKVService_Put_EmptyKeyAndValue(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			expected, encErr := kv.EncodePut([]byte(""), []byte(""))
			if encErr != nil {
				t.Fatalf("EncodePut error: %v", encErr)
			}
			if len(cmd) != len(expected) {
				t.Fatalf("expected cmd length %d, got %d", len(expected), len(cmd))
			}
			return sm.Result{}, nil
		},
	}

	svc := NewKVService(host, 1)
	err := svc.Put(context.Background(), "", []byte(""))
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestKVService_Get_EmptyKey(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			key, ok := query.([]byte)
			if !ok {
				t.Fatalf("expected []byte query, got %T", query)
			}
			if len(key) != 0 {
				t.Fatalf("expected empty key, got %v", key)
			}
			return []byte("empty-key-value"), nil
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.Get(context.Background(), "")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if string(val) != "empty-key-value" {
		t.Fatalf("expected empty-key-value, got %s", string(val))
	}
}

func TestKVService_Put_LargeValue(t *testing.T) {
	largeVal := make([]byte, 64*1024) // 64KB
	for i := range largeVal {
		largeVal[i] = byte(i % 256)
	}

	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, nil
		},
	}

	svc := NewKVService(host, 1)
	err := svc.Put(context.Background(), "big", largeVal)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestKVService_Get_NilResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			// Return nil value (not []byte typed nil).
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.Get(context.Background(), "key")
	if err == nil {
		t.Fatal("expected error for nil result, got nil")
	}
	if val != nil {
		t.Fatalf("expected nil val, got %v", val)
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_List_NilResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "")
	if err != nil {
		t.Fatalf("expected no error for nil result, got %v", err)
	}
	if keys != nil {
		t.Fatalf("expected nil keys, got %v", keys)
	}
}

func TestAdminService_Peers_LeaderIDZero(t *testing.T) {
	host := &mockHost{
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				ShardInfoList: []quicraft.ShardInfo{
					{
						ShardID:  1,
						LeaderID: 0, // No known leader.
						Nodes: map[uint64]string{
							1: "10.0.0.1:9100",
						},
					},
				},
			}
		},
	}

	svc := NewAdminService(host)
	pi, err := svc.Peers(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(pi.Shards) != 1 {
		t.Fatalf("expected 1 shard, got %d", len(pi.Shards))
	}
	if pi.Shards[0].LeaderID != 0 {
		t.Fatalf("expected LeaderID 0, got %d", pi.Shards[0].LeaderID)
	}
	// No peer should be marked leader when LeaderID is 0.
	for _, p := range pi.Shards[0].Peers {
		if p.IsLeader {
			t.Fatalf("no peer should be leader when LeaderID=0, but replica %d is", p.ReplicaID)
		}
	}
}

func TestAdminService_Status_NoShards(t *testing.T) {
	host := &mockHost{
		idFn: func() string { return "solo" },
		getNodeHostInfoFn: func(_ quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				RaftAddress:   "127.0.0.1:9100",
				ShardInfoList: nil,
			}
		},
		shardCountFn: func() int { return 0 },
		isDrainingFn: func() bool { return false },
	}

	svc := NewAdminService(host)
	si, err := svc.Status(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if si.IsLeader {
		t.Fatal("expected IsLeader=false with no shards")
	}
	if si.LeaderID != 0 {
		t.Fatalf("expected LeaderID 0, got %d", si.LeaderID)
	}
	if si.ShardCount != 0 {
		t.Fatalf("expected ShardCount 0, got %d", si.ShardCount)
	}
}

// ---------------------------------------------------------------------------
// Error type assertion tests (typed assertions, not errors.As)
// ---------------------------------------------------------------------------

func TestErrorTypes_AreDistinct(t *testing.T) {
	// Verify that each error type is assignable and distinct.
	var _ error = &KeyNotFoundError{}
	var _ error = &ProposeError{Err: errors.New("x")}
	var _ error = &ReadError{Err: errors.New("x")}
	var _ error = &NotLeaderError{}
	var _ error = &MembershipError{Err: errors.New("x")}
	var _ error = &SnapshotRequestError{Err: errors.New("x")}
	var _ error = &DrainError{Err: errors.New("x")}
	var _ error = &unexpectedResultTypeError{}
}

func TestKVService_Delete_NotLeaderError_CarriesFields(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       99,
				LeaderID:      7,
				LeaderAddress: "192.168.1.7:9100",
			}
		},
	}

	svc := NewKVService(host, 99)
	err := svc.Delete(context.Background(), "key")

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T", err)
	}
	if nle.ShardID != 99 {
		t.Fatalf("expected ShardID 99, got %d", nle.ShardID)
	}
	if nle.LeaderID != 7 {
		t.Fatalf("expected LeaderID 7, got %d", nle.LeaderID)
	}
	if nle.LeaderAddress != "192.168.1.7:9100" {
		t.Fatalf("expected LeaderAddress 192.168.1.7:9100, got %s", nle.LeaderAddress)
	}
}

func TestKVService_List_KeyNotFoundError(t *testing.T) {
	// List goes through translateReadError, verify KeyNotFoundError is handled.
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &kv.KeyNotFoundError{Key: "scan-miss"}
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.List(context.Background(), "scan")
	if keys != nil {
		t.Fatalf("expected nil keys, got %v", keys)
	}

	var knf *KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *KeyNotFoundError, got %T: %v", err, err)
	}
	if knf.Key != "scan-miss" {
		t.Fatalf("expected key scan-miss, got %s", knf.Key)
	}
}

func TestKVService_Get_KeyNotFoundError_EmptyKey(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &kv.KeyNotFoundError{Key: ""}
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.Get(context.Background(), "")
	if val != nil {
		t.Fatalf("expected nil value, got %v", val)
	}

	var knf *KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *KeyNotFoundError, got %T: %v", err, err)
	}
	if knf.Key != "" {
		t.Fatalf("expected empty key, got %q", knf.Key)
	}
}

// ---------------------------------------------------------------------------
// KVService.Scan
// ---------------------------------------------------------------------------

func TestKVService_Scan(t *testing.T) {
	expected := map[string][]byte{
		"app/key1": []byte("v1"),
		"app/key2": []byte("v2"),
	}
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return expected, nil
		},
	}
	svc := NewKVService(host, 1)
	result, err := svc.Scan(context.Background(), "app/")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(result))
	}
	if string(result["app/key1"]) != "v1" {
		t.Errorf("key1 = %q, want %q", result["app/key1"], "v1")
	}
}

func TestKVService_Scan_NilResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}
	svc := NewKVService(host, 1)
	result, err := svc.Scan(context.Background(), "empty/")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if result != nil {
		t.Fatalf("expected nil result, got %v", result)
	}
}

func TestKVService_Scan_ReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("read failed")
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.Scan(context.Background(), "prefix/")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestKVService_Scan_UnexpectedType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not a map", nil
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.Scan(context.Background(), "prefix/")
	if err == nil {
		t.Fatal("expected error")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// AdminService.Capabilities
// ---------------------------------------------------------------------------

func TestAdminService_Capabilities(t *testing.T) {
	svc := NewAdminService(&mockHost{})
	caps, err := svc.Capabilities(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if caps == nil {
		t.Fatal("expected non-nil capabilities")
	}
}

// TestAdminService_Capabilities_ProfileCarriesWireVersion pins that a
// per-node profile (an SDK node, standalone or raft) reports the build's wire
// version whatever value the composition root put in it.
func TestAdminService_Capabilities_ProfileCarriesWireVersion(t *testing.T) {
	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			for _, given := range []uint32{0, capabilities.WireVersion + 9} {
				svc := NewAdminService(&mockHost{}, WithCapabilityProfile(capabilities.Capabilities{Mode: mode, WireVersion: given}))
				caps, err := svc.Capabilities(context.Background())
				if err != nil {
					t.Fatalf("Capabilities: %v", err)
				}
				if caps.WireVersion != capabilities.WireVersion {
					t.Fatalf("WireVersion = %d with profile value %d, want %d", caps.WireVersion, given, capabilities.WireVersion)
				}
				if caps.Mode != mode {
					t.Fatalf("Mode = %q, want %q", caps.Mode, mode)
				}
			}
		})
	}
}

// gatedMockHost is a mockHost that gates features: FeatureEnabled reports
// exactly the features in on.
type gatedMockHost struct {
	*mockHost
	on map[feature.Feature]bool
}

func (h *gatedMockHost) FeatureEnabled(_ uint64, f feature.Feature) bool { return h.on[f] }

// TestAdminService_Capabilities_ActiveFeaturesFollowTheHost pins Q5 (b) of
// docs/rolling-upgrades/engineering.md: the report lists a gated feature
// only when the host enables it, and a host that gates nothing (a
// standalone node) lists every feature of the build, with or without a
// pinned profile.
func TestAdminService_Capabilities_ActiveFeaturesFollowTheHost(t *testing.T) {
	profile := WithCapabilityProfile(capabilities.Capabilities{Mode: capabilities.ModeRaft})
	for name, opts := range map[string][]AdminServiceOption{"global": nil, "profile": {profile}} {
		t.Run(name, func(t *testing.T) {
			gated := NewAdminService(&gatedMockHost{mockHost: &mockHost{}, on: map[feature.Feature]bool{featuregate.PendingUserTTL: true}}, opts...)
			caps, err := gated.Capabilities(context.Background())
			if err != nil {
				t.Fatalf("Capabilities: %v", err)
			}
			if want := []string{string(featuregate.PendingUserTTL)}; !slices.Equal(caps.ActiveFeatures, want) {
				t.Fatalf("gated host ActiveFeatures = %v, want %v", caps.ActiveFeatures, want)
			}
			none := NewAdminService(&gatedMockHost{mockHost: &mockHost{}}, opts...)
			caps, err = none.Capabilities(context.Background())
			if err != nil {
				t.Fatalf("Capabilities: %v", err)
			}
			if caps.ActiveFeatures == nil || len(caps.ActiveFeatures) != 0 {
				t.Fatalf("nothing activated: ActiveFeatures = %#v, want empty and non-nil", caps.ActiveFeatures)
			}
			plain := NewAdminService(&mockHost{}, opts...)
			caps, err = plain.Capabilities(context.Background())
			if err != nil {
				t.Fatalf("Capabilities: %v", err)
			}
			if want := featuregate.SupportedNames(); !slices.Equal(caps.ActiveFeatures, want) {
				t.Fatalf("ungated host ActiveFeatures = %v, want %v", caps.ActiveFeatures, want)
			}
		})
	}
}

// TestAdminService_Capabilities_ReportsAFeatureOnceActive (go-qrdb#3307):
// one admin service asks its host at every report, so a feature the cluster
// activates while the node runs appears in the next one, and not before.
func TestAdminService_Capabilities_ReportsAFeatureOnceActive(t *testing.T) {
	on := map[feature.Feature]bool{}
	svc := NewAdminService(&gatedMockHost{mockHost: &mockHost{}, on: on})
	for _, active := range []bool{false, true} {
		on[featuregate.PendingUserTTL] = active
		caps, err := svc.Capabilities(context.Background())
		if err != nil {
			t.Fatalf("Capabilities: %v", err)
		}
		if got := slices.Contains(caps.ActiveFeatures, string(featuregate.PendingUserTTL)); got != active {
			t.Fatalf("active %v: reported %v in %v", active, got, caps.ActiveFeatures)
		}
	}
}

// ---------------------------------------------------------------------------
// KVService with codec manager (nil = backward compat)
// ---------------------------------------------------------------------------

func TestKVService_NilCodec_PutGetPassthrough(t *testing.T) {
	var storedValue []byte
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			// Extract the value from the encoded command by decoding
			// the put command format.
			storedValue = make([]byte, len(cmd))
			copy(storedValue, cmd)
			return sm.Result{Value: 1}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			return []byte("raw-value"), nil
		},
	}

	// No codec option = nil codec, values pass through unmodified.
	svc := NewKVService(host, 1)

	if err := svc.Put(context.Background(), "key", []byte("raw-value")); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}

	got, err := svc.Get(context.Background(), "key")
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != "raw-value" {
		t.Errorf("Get: got %q, want %q", string(got), "raw-value")
	}
}

// TestKVService_PutGetRoundTripsRawBytes verifies that KVService passes values
// through verbatim. Previously, attaching a codec manager caused silent data
// corruption by re-encoding opaque []byte payloads, breaking all callers that
// stored pre-serialized structs (tenants, users, roles, certs).
func TestKVService_PutGetRoundTripsRawBytes(t *testing.T) {
	tests := []struct {
		name  string
		value []byte
	}{
		{"json struct bytes", []byte(`{"arbitrary":"json","nested":{"x":1}}`)},
		{"raw binary bytes", []byte{0x00, 0x01, 0xff, 0xfe, 0x80}},
		{"plain string bytes", []byte("hello world")},
		{"empty bytes", []byte{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stored := make([]byte, len(tt.value))
			copy(stored, tt.value)

			host := &mockHost{
				syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
					return sm.Result{Value: 1}, nil
				},
				syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
					return stored, nil
				},
			}

			svc := NewKVService(host, 1)

			if err := svc.Put(context.Background(), "key", tt.value); err != nil {
				t.Fatalf("Put: %v", err)
			}

			got, err := svc.Get(context.Background(), "key")
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if string(got) != string(stored) {
				t.Errorf("round-trip mismatch: got %q, want %q", got, stored)
			}
		})
	}
}

// TestKVService_PutGetStaleRoundTripsRawBytes verifies GetStale also passes
// values through verbatim without any codec transformation.
func TestKVService_PutGetStaleRoundTripsRawBytes(t *testing.T) {
	payload := []byte(`{"id":"t1","name":"T1","isolation_type":"prefix"}`)

	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return payload, nil
		},
	}

	svc := NewKVService(host, 1)

	if err := svc.Put(context.Background(), "key", payload); err != nil {
		t.Fatalf("Put: %v", err)
	}

	got, err := svc.GetStale(context.Background(), "key")
	if err != nil {
		t.Fatalf("GetStale: %v", err)
	}
	if string(got) != string(payload) {
		t.Errorf("stale round-trip mismatch: got %q, want %q", got, payload)
	}
}

// ---------------------------------------------------------------------------
// AdminService shard management tests
// ---------------------------------------------------------------------------

// dummyCreateFunc is a no-op state machine factory for testing.
func dummyCreateFunc(shardID, replicaID uint64) interface{} {
	return nil
}

func TestAdminService_StartShard_Success(t *testing.T) {
	var capturedMembers map[uint64]string
	var capturedJoin bool
	var capturedCfg config.Config

	host := &mockHost{
		startShardFn: func(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
			capturedMembers = members
			capturedJoin = join
			capturedCfg = cfg
			return nil
		},
	}

	svc := NewAdminService(host,
		WithStateMachineFactory(dummyCreateFunc),
		WithDefaultShardConfig(config.Config{
			CheckQuorum: config.BoolPtr(true),
			PreVote:     config.BoolPtr(true),
		}),
	)

	req := &StartShardRequest{
		ShardID:   100,
		ReplicaID: 1,
		Members:   map[uint64]string{1: "127.0.0.1:9100", 2: "127.0.0.1:9200"},
		Join:      false,
	}

	err := svc.StartShard(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(capturedMembers) != 2 {
		t.Errorf("expected 2 members, got %d", len(capturedMembers))
	}
	if capturedJoin {
		t.Error("expected join to be false")
	}
	if capturedCfg.ShardID != 100 {
		t.Errorf("expected ShardID 100, got %d", capturedCfg.ShardID)
	}
	if capturedCfg.ReplicaID != 1 {
		t.Errorf("expected ReplicaID 1, got %d", capturedCfg.ReplicaID)
	}
	// Verify default config fields are preserved.
	if !capturedCfg.GetCheckQuorum() {
		t.Error("expected CheckQuorum to be true from default config")
	}
	if !capturedCfg.GetPreVote() {
		t.Error("expected PreVote to be true from default config")
	}
}

func TestAdminService_StartShard_NoFactory(t *testing.T) {
	svc := NewAdminService(&mockHost{})

	err := svc.StartShard(context.Background(), &StartShardRequest{
		ShardID:   1,
		ReplicaID: 1,
		Members:   map[uint64]string{1: "127.0.0.1:9100"},
	})

	if err == nil {
		t.Fatal("expected error when no state machine factory is configured")
	}

	var noFactory *NoStateMachineFactoryError
	if !errors.As(err, &noFactory) {
		t.Errorf("expected NoStateMachineFactoryError, got %T: %v", err, err)
	}
}

func TestAdminService_StartShard_HostError(t *testing.T) {
	hostErr := errors.New("shard already exists")
	host := &mockHost{
		startShardFn: func(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
			return hostErr
		},
	}

	svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))

	err := svc.StartShard(context.Background(), &StartShardRequest{
		ShardID:   1,
		ReplicaID: 1,
		Members:   map[uint64]string{1: "127.0.0.1:9100"},
	})

	if err == nil {
		t.Fatal("expected error from host.StartShard failure")
	}

	var shardErr *ShardStartError
	if !errors.As(err, &shardErr) {
		t.Fatalf("expected ShardStartError, got %T: %v", err, err)
	}
	if shardErr.ShardID != 1 {
		t.Errorf("expected ShardID 1, got %d", shardErr.ShardID)
	}
	if shardErr.Unwrap() != hostErr {
		t.Error("Unwrap did not return the host error")
	}
}

func TestAdminService_StopShard_Success(t *testing.T) {
	var capturedShardID uint64
	host := &mockHost{
		stopShardFn: func(shardID uint64) error {
			capturedShardID = shardID
			return nil
		},
	}

	svc := NewAdminService(host)
	err := svc.StopShard(context.Background(), 42)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if capturedShardID != 42 {
		t.Errorf("expected shardID 42, got %d", capturedShardID)
	}
}

func TestAdminService_StopShard_Error(t *testing.T) {
	hostErr := errors.New("shard not loaded")
	host := &mockHost{
		stopShardFn: func(shardID uint64) error {
			return hostErr
		},
	}

	svc := NewAdminService(host)
	err := svc.StopShard(context.Background(), 99)
	if err == nil {
		t.Fatal("expected error from host.StopShard failure")
	}

	var stopErr *ShardStopError
	if !errors.As(err, &stopErr) {
		t.Fatalf("expected ShardStopError, got %T: %v", err, err)
	}
	if stopErr.ShardID != 99 {
		t.Errorf("expected ShardID 99, got %d", stopErr.ShardID)
	}
	if stopErr.Unwrap() != hostErr {
		t.Error("Unwrap did not return the host error")
	}
}

func TestAdminService_GetShardState_Success(t *testing.T) {
	host := &mockHost{
		getShardRaftStateFn: func(shardID uint64) (uint64, uint64, error) {
			return 5, 3, nil // configChangeIndex=5, term=3
		},
		getLeaderIDFn: func(shardID uint64) (uint64, bool, error) {
			return 2, true, nil // leaderID=2, hasLeader=true
		},
	}

	svc := NewAdminService(host)
	resp, err := svc.GetShardState(context.Background(), 10)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if resp.ShardID != 10 {
		t.Errorf("expected ShardID 10, got %d", resp.ShardID)
	}
	if resp.ConfigChangeIndex != 5 {
		t.Errorf("expected ConfigChangeIndex 5, got %d", resp.ConfigChangeIndex)
	}
	if resp.Term != 3 {
		t.Errorf("expected Term 3, got %d", resp.Term)
	}
	if resp.LeaderID != 2 {
		t.Errorf("expected LeaderID 2, got %d", resp.LeaderID)
	}
	if !resp.HasLeader {
		t.Error("expected HasLeader to be true")
	}
}

func TestAdminService_GetShardState_RaftStateError(t *testing.T) {
	hostErr := errors.New("shard not found")
	host := &mockHost{
		getShardRaftStateFn: func(shardID uint64) (uint64, uint64, error) {
			return 0, 0, hostErr
		},
	}

	svc := NewAdminService(host)
	resp, err := svc.GetShardState(context.Background(), 7)
	if resp != nil {
		t.Error("expected nil response on error")
	}
	if err == nil {
		t.Fatal("expected error from GetShardRaftState failure")
	}

	var stateErr *ShardStateError
	if !errors.As(err, &stateErr) {
		t.Fatalf("expected ShardStateError, got %T: %v", err, err)
	}
	if stateErr.ShardID != 7 {
		t.Errorf("expected ShardID 7, got %d", stateErr.ShardID)
	}
	if stateErr.Unwrap() != hostErr {
		t.Error("Unwrap did not return the host error")
	}
}

func TestAdminService_GetShardState_LeaderIDError(t *testing.T) {
	hostErr := errors.New("leader lookup failed")
	host := &mockHost{
		getShardRaftStateFn: func(shardID uint64) (uint64, uint64, error) {
			return 5, 3, nil
		},
		getLeaderIDFn: func(shardID uint64) (uint64, bool, error) {
			return 0, false, hostErr
		},
	}

	svc := NewAdminService(host)
	resp, err := svc.GetShardState(context.Background(), 7)
	if resp != nil {
		t.Error("expected nil response on error")
	}
	if err == nil {
		t.Fatal("expected error from LeaderID failure")
	}

	var stateErr *ShardStateError
	if !errors.As(err, &stateErr) {
		t.Fatalf("expected ShardStateError, got %T: %v", err, err)
	}
	if stateErr.ShardID != 7 {
		t.Errorf("expected ShardID 7, got %d", stateErr.ShardID)
	}
	if stateErr.Unwrap() != hostErr {
		t.Error("Unwrap did not return the host error")
	}
}

func TestAdminService_GetTopology_Success(t *testing.T) {
	host := &mockHost{
		idFn:          func() string { return "node-abc" },
		raftAddressFn: func() string { return "10.0.0.1:9100" },
		shardCountFn:  func() int { return 2 },
		getNodeHostInfoFn: func(opt quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				RaftAddress: "10.0.0.1:9100",
				ShardInfoList: []quicraft.ShardInfo{
					{
						ShardID:   1,
						ReplicaID: 1,
						IsLeader:  true,
						LeaderID:  1,
						Nodes:     map[uint64]string{1: "10.0.0.1:9100", 2: "10.0.0.2:9100"},
					},
					{
						ShardID:   2,
						ReplicaID: 3,
						IsLeader:  false,
						LeaderID:  4,
						Nodes:     map[uint64]string{3: "10.0.0.1:9100", 4: "10.0.0.3:9100"},
					},
				},
			}
		},
	}

	svc := NewAdminService(host)
	resp, err := svc.GetTopology(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if resp.NodeID != "node-abc" {
		t.Errorf("expected NodeID 'node-abc', got %q", resp.NodeID)
	}
	if resp.RaftAddress != "10.0.0.1:9100" {
		t.Errorf("expected RaftAddress '10.0.0.1:9100', got %q", resp.RaftAddress)
	}
	if resp.ShardCount != 2 {
		t.Errorf("expected ShardCount 2, got %d", resp.ShardCount)
	}
	if len(resp.Shards) != 2 {
		t.Fatalf("expected 2 shards, got %d", len(resp.Shards))
	}

	shard0 := resp.Shards[0]
	if shard0.ShardID != 1 {
		t.Errorf("shard[0] ShardID: expected 1, got %d", shard0.ShardID)
	}
	if shard0.ReplicaID != 1 {
		t.Errorf("shard[0] ReplicaID: expected 1, got %d", shard0.ReplicaID)
	}
	if !shard0.IsLeader {
		t.Error("shard[0] expected IsLeader true")
	}
	if shard0.LeaderID != 1 {
		t.Errorf("shard[0] LeaderID: expected 1, got %d", shard0.LeaderID)
	}
	if len(shard0.Nodes) != 2 {
		t.Errorf("shard[0] Nodes: expected 2, got %d", len(shard0.Nodes))
	}

	shard1 := resp.Shards[1]
	if shard1.ShardID != 2 {
		t.Errorf("shard[1] ShardID: expected 2, got %d", shard1.ShardID)
	}
	if shard1.IsLeader {
		t.Error("shard[1] expected IsLeader false")
	}
}

func TestAdminService_GetTopology_EmptyShards(t *testing.T) {
	host := &mockHost{
		idFn:          func() string { return "node-empty" },
		raftAddressFn: func() string { return "10.0.0.1:9100" },
		shardCountFn:  func() int { return 0 },
		getNodeHostInfoFn: func(opt quicraft.NodeHostInfoOption) *quicraft.NodeHostInfo {
			return &quicraft.NodeHostInfo{
				RaftAddress:   "10.0.0.1:9100",
				ShardInfoList: nil,
			}
		},
	}

	svc := NewAdminService(host)
	resp, err := svc.GetTopology(context.Background())
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if resp.NodeID != "node-empty" {
		t.Errorf("expected NodeID 'node-empty', got %q", resp.NodeID)
	}
	if resp.ShardCount != 0 {
		t.Errorf("expected ShardCount 0, got %d", resp.ShardCount)
	}
	if len(resp.Shards) != 0 {
		t.Errorf("expected 0 shards, got %d", len(resp.Shards))
	}
}

func TestAdminService_StartShard_JoinExistingCluster(t *testing.T) {
	var capturedJoin bool
	host := &mockHost{
		startShardFn: func(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
			capturedJoin = join
			return nil
		},
	}

	svc := NewAdminService(host, WithStateMachineFactory(dummyCreateFunc))

	err := svc.StartShard(context.Background(), &StartShardRequest{
		ShardID:   5,
		ReplicaID: 3,
		Members:   nil,
		Join:      true,
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !capturedJoin {
		t.Error("expected join to be true")
	}
}

// ---------------------------------------------------------------------------
// Shard management error type tests
// ---------------------------------------------------------------------------

func TestShardStartError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("disk full")
	err := &ShardStartError{ShardID: 42, Err: inner}

	want := "service: start shard 42 failed: disk full"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
	if err.Unwrap() != inner {
		t.Error("Unwrap did not return the inner error")
	}
}

func TestShardStopError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("not loaded")
	err := &ShardStopError{ShardID: 7, Err: inner}

	want := "service: stop shard 7 failed: not loaded"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
	if err.Unwrap() != inner {
		t.Error("Unwrap did not return the inner error")
	}
}

func TestShardStateError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("shard unavailable")
	err := &ShardStateError{ShardID: 99, Err: inner}

	want := "service: get shard state 99 failed: shard unavailable"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
	if err.Unwrap() != inner {
		t.Error("Unwrap did not return the inner error")
	}
}

func TestNoStateMachineFactoryError_Error(t *testing.T) {
	err := &NoStateMachineFactoryError{}
	want := "service: no state machine factory configured"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
}

// ---------------------------------------------------------------------------
// AdminService option tests
// ---------------------------------------------------------------------------

func TestWithStateMachineFactory_SetsFactory(t *testing.T) {
	called := false
	factory := sm.CreateFunc(func(shardID, replicaID uint64) interface{} {
		called = true
		return nil
	})

	host := &mockHost{
		startShardFn: func(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
			create(1, 1)
			return nil
		},
	}

	svc := NewAdminService(host, WithStateMachineFactory(factory))
	err := svc.StartShard(context.Background(), &StartShardRequest{
		ShardID:   1,
		ReplicaID: 1,
		Members:   map[uint64]string{1: "127.0.0.1:9100"},
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if !called {
		t.Error("expected factory to be called by host.StartShard")
	}
}

func TestWithDefaultShardConfig_OverridesShardAndReplicaID(t *testing.T) {
	var capturedCfg config.Config
	host := &mockHost{
		startShardFn: func(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
			capturedCfg = cfg
			return nil
		},
	}

	defaultCfg := config.Config{
		ShardID:     999, // Should be overridden
		ReplicaID:   999, // Should be overridden
		CheckQuorum: config.BoolPtr(true),
		PreVote:     config.BoolPtr(true),
	}

	svc := NewAdminService(host,
		WithStateMachineFactory(dummyCreateFunc),
		WithDefaultShardConfig(defaultCfg),
	)

	err := svc.StartShard(context.Background(), &StartShardRequest{
		ShardID:   50,
		ReplicaID: 3,
		Members:   map[uint64]string{3: "10.0.0.1:9100"},
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if capturedCfg.ShardID != 50 {
		t.Errorf("expected ShardID 50, got %d", capturedCfg.ShardID)
	}
	if capturedCfg.ReplicaID != 3 {
		t.Errorf("expected ReplicaID 3, got %d", capturedCfg.ReplicaID)
	}
	if !capturedCfg.GetCheckQuorum() {
		t.Error("expected CheckQuorum from default config to be preserved")
	}
	if !capturedCfg.GetPreVote() {
		t.Error("expected PreVote from default config to be preserved")
	}
}

func TestAdminService_GetShardState_NoLeader(t *testing.T) {
	host := &mockHost{
		getShardRaftStateFn: func(shardID uint64) (uint64, uint64, error) {
			return 0, 1, nil
		},
		getLeaderIDFn: func(shardID uint64) (uint64, bool, error) {
			return 0, false, nil
		},
	}

	svc := NewAdminService(host)
	resp, err := svc.GetShardState(context.Background(), 5)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if resp.HasLeader {
		t.Error("expected HasLeader to be false")
	}
	if resp.LeaderID != 0 {
		t.Errorf("expected LeaderID 0, got %d", resp.LeaderID)
	}
}
