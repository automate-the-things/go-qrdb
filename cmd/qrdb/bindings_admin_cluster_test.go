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

package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// clusterAdminService is a mockAdminService that also implements the
// optional cluster-admin capabilities (service.ObserverMemberAdder,
// service.LeaderTransferrer, service.ReplicaStateHasher) and records the
// arguments every cluster-admin call receives. The plain mockAdminService
// stays without these capabilities, so tests of the unsupported path keep it.
type clusterAdminService struct {
	*mockAdminService

	err error

	observerShard, observerReplica uint64
	observerAddr, observerIdentity string

	transferShard, transferReplica uint64

	startReq *service.StartShardRequest

	stopShard  uint64
	stopCalled bool

	hashShards []uint64
	hashes     *service.StateHashesResponse
}

var (
	_ service.ObserverMemberAdder = (*clusterAdminService)(nil)
	_ service.LeaderTransferrer   = (*clusterAdminService)(nil)
	_ service.ReplicaStateHasher  = (*clusterAdminService)(nil)
)

func newClusterAdminService() *clusterAdminService {
	return &clusterAdminService{mockAdminService: newMockAdminService()}
}

func (m *clusterAdminService) AddObserverMember(_ context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	m.observerShard, m.observerReplica, m.observerAddr, m.observerIdentity = shardID, replicaID, raftAddr, identity
	return m.err
}

func (m *clusterAdminService) TransferLeadership(_ context.Context, shardID, targetReplicaID uint64) error {
	m.transferShard, m.transferReplica = shardID, targetReplicaID
	return m.err
}

func (m *clusterAdminService) StartShard(_ context.Context, req *service.StartShardRequest) error {
	m.startReq = req
	return m.err
}

func (m *clusterAdminService) StopShard(_ context.Context, shardID uint64) error {
	m.stopShard, m.stopCalled = shardID, true
	return m.err
}

func (m *clusterAdminService) StateHashes(_ context.Context, shardIDs []uint64) (*service.StateHashesResponse, error) {
	m.hashShards = shardIDs
	if m.err != nil {
		return nil, m.err
	}
	return m.hashes, nil
}

func newClusterAdminBinding(t *testing.T, admin service.AdminServicer) *AdminBinding {
	t.Helper()
	return NewAdminBinding(testLogger(t), newTestConnectionBinding(t, newMockKVService(), admin))
}

func notConnectedAdminBinding(t *testing.T) *AdminBinding {
	t.Helper()
	return NewAdminBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
}

func requireNotConnected(t *testing.T, err error) {
	t.Helper()
	var nce *NotConnectedError
	if !errors.As(err, &nce) {
		t.Fatalf("expected *NotConnectedError, got %T: %v", err, err)
	}
}

func requireServiceError(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "cluster admin boom") {
		t.Fatalf("expected the service error to surface, got %v", err)
	}
}

func TestAdminBinding_AddObserver(t *testing.T) {
	t.Run("arguments reach the service", func(t *testing.T) {
		admin := newClusterAdminService()
		b := newClusterAdminBinding(t, admin)
		if err := b.AddObserver(1, 4, "10.0.0.4:7000", "node-4"); err != nil {
			t.Fatalf("AddObserver: %v", err)
		}
		if admin.observerShard != 1 || admin.observerReplica != 4 ||
			admin.observerAddr != "10.0.0.4:7000" || admin.observerIdentity != "node-4" {
			t.Errorf("service got shard=%d replica=%d addr=%q identity=%q",
				admin.observerShard, admin.observerReplica, admin.observerAddr, admin.observerIdentity)
		}
	})
	t.Run("service error surfaces", func(t *testing.T) {
		admin := newClusterAdminService()
		admin.err = errors.New("cluster admin boom")
		requireServiceError(t, newClusterAdminBinding(t, admin).AddObserver(1, 4, "10.0.0.4:7000", ""))
	})
	t.Run("not connected", func(t *testing.T) {
		requireNotConnected(t, notConnectedAdminBinding(t).AddObserver(1, 4, "10.0.0.4:7000", ""))
	})
	t.Run("service without the capability", func(t *testing.T) {
		err := newClusterAdminBinding(t, newMockAdminService()).AddObserver(1, 4, "10.0.0.4:7000", "")
		var unsupported *service.ClusterJoinRequestReviewUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("expected a typed unsupported error, got %T: %v", err, err)
		}
	})
}

func TestAdminBinding_TransferLeadership(t *testing.T) {
	t.Run("arguments reach the service", func(t *testing.T) {
		admin := newClusterAdminService()
		b := newClusterAdminBinding(t, admin)
		if err := b.TransferLeadership(1, 2); err != nil {
			t.Fatalf("TransferLeadership: %v", err)
		}
		if admin.transferShard != 1 || admin.transferReplica != 2 {
			t.Errorf("service got shard=%d replica=%d, want 1/2", admin.transferShard, admin.transferReplica)
		}
	})
	t.Run("service error surfaces", func(t *testing.T) {
		admin := newClusterAdminService()
		admin.err = errors.New("cluster admin boom")
		requireServiceError(t, newClusterAdminBinding(t, admin).TransferLeadership(1, 2))
	})
	t.Run("not connected", func(t *testing.T) {
		requireNotConnected(t, notConnectedAdminBinding(t).TransferLeadership(1, 2))
	})
	t.Run("service without the capability", func(t *testing.T) {
		err := newClusterAdminBinding(t, newMockAdminService()).TransferLeadership(1, 2)
		var unsupported *service.LeaderTransferUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("expected a typed unsupported error, got %T: %v", err, err)
		}
	})
}

func TestAdminBinding_StartShard(t *testing.T) {
	t.Run("members and join reach the service", func(t *testing.T) {
		admin := newClusterAdminService()
		b := newClusterAdminBinding(t, admin)
		req := &transport.StartShardRequest{
			ShardID:   7,
			ReplicaID: 3,
			Members:   map[uint64]string{1: "10.0.0.1:7000", 3: "10.0.0.3:7000"},
			Join:      true,
		}
		if err := b.StartShard(req); err != nil {
			t.Fatalf("StartShard: %v", err)
		}
		got := admin.startReq
		if got == nil {
			t.Fatal("service StartShard was not called")
		}
		if got.ShardID != 7 || got.ReplicaID != 3 || !got.Join ||
			len(got.Members) != 2 || got.Members[1] != "10.0.0.1:7000" || got.Members[3] != "10.0.0.3:7000" {
			t.Errorf("service got %+v", got)
		}
	})
	t.Run("service error surfaces", func(t *testing.T) {
		admin := newClusterAdminService()
		admin.err = errors.New("cluster admin boom")
		requireServiceError(t, newClusterAdminBinding(t, admin).StartShard(&transport.StartShardRequest{ShardID: 7, ReplicaID: 1}))
	})
	t.Run("not connected", func(t *testing.T) {
		requireNotConnected(t, notConnectedAdminBinding(t).StartShard(&transport.StartShardRequest{ShardID: 7}))
	})
}

func TestAdminBinding_StopShard(t *testing.T) {
	t.Run("shard reaches the service", func(t *testing.T) {
		admin := newClusterAdminService()
		if err := newClusterAdminBinding(t, admin).StopShard(5); err != nil {
			t.Fatalf("StopShard: %v", err)
		}
		if !admin.stopCalled || admin.stopShard != 5 {
			t.Errorf("service got called=%v shard=%d, want shard 5", admin.stopCalled, admin.stopShard)
		}
	})
	t.Run("service error surfaces", func(t *testing.T) {
		admin := newClusterAdminService()
		admin.err = errors.New("cluster admin boom")
		requireServiceError(t, newClusterAdminBinding(t, admin).StopShard(5))
	})
	t.Run("not connected", func(t *testing.T) {
		requireNotConnected(t, notConnectedAdminBinding(t).StopShard(5))
	})
}

func TestAdminBinding_StateHashes(t *testing.T) {
	t.Run("shards reach the service and the hashes come back", func(t *testing.T) {
		admin := newClusterAdminService()
		admin.hashes = &service.StateHashesResponse{
			NodeID:   "node-1",
			Replicas: []service.ReplicaStateHash{{ShardID: 1, ReplicaID: 1, AppliedIndex: 42}},
		}
		resp, err := newClusterAdminBinding(t, admin).StateHashes([]uint64{1, 2})
		if err != nil {
			t.Fatalf("StateHashes: %v", err)
		}
		if len(admin.hashShards) != 2 || admin.hashShards[0] != 1 || admin.hashShards[1] != 2 {
			t.Errorf("service got shards %v, want [1 2]", admin.hashShards)
		}
		if resp == nil || resp.NodeID != "node-1" || len(resp.Replicas) != 1 ||
			resp.Replicas[0].ShardID != 1 || resp.Replicas[0].AppliedIndex != 42 {
			t.Errorf("response %+v, want node-1 with shard 1 at index 42", resp)
		}
	})
	t.Run("service error surfaces", func(t *testing.T) {
		admin := newClusterAdminService()
		admin.err = errors.New("cluster admin boom")
		_, err := newClusterAdminBinding(t, admin).StateHashes(nil)
		requireServiceError(t, err)
	})
	t.Run("not connected", func(t *testing.T) {
		_, err := notConnectedAdminBinding(t).StateHashes(nil)
		requireNotConnected(t, err)
	})
	t.Run("service without the capability", func(t *testing.T) {
		resp, err := newClusterAdminBinding(t, newMockAdminService()).StateHashes(nil)
		var unsupported *transport.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("expected *transport.CapabilityUnsupportedError, got %T: %v", err, err)
		}
		if resp != nil {
			t.Errorf("expected no response, got %+v", resp)
		}
	})
}
