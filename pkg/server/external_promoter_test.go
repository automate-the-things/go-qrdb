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

package server_test

import (
	"bytes"
	"context"
	"maps"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// mapKV is the placement store's backing of a program outside pkg/server.
type mapKV map[string][]byte

func (m mapKV) Put(_ context.Context, key string, value []byte) error {
	m[key] = bytes.Clone(value)
	return nil
}

func (m mapKV) Get(_ context.Context, key string) ([]byte, error) { return m[key], nil }

func (m mapKV) Delete(_ context.Context, key string) error {
	delete(m, key)
	return nil
}

func (m mapKV) Scan(_ context.Context, prefix string, fn func(string, []byte) error) error {
	for key, value := range maps.Clone(m) {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if err := fn(key, value); err != nil {
			return err
		}
	}
	return nil
}

func (m mapKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	if !bytes.Equal(m[key], expected) {
		return false, nil
	}
	m[key] = bytes.Clone(next)
	return true, nil
}

// attachedShards is a ShardLifecycle of a program outside pkg/server.
type attachedShards map[server.StartedShard]bool

func (a attachedShards) Attach(_ context.Context, tenantID, db string) error {
	a[server.StartedShard{TenantID: tenantID, Database: db}] = true
	return nil
}

func (a attachedShards) Close(tenantID, db string) error {
	delete(a, server.StartedShard{TenantID: tenantID, Database: db})
	return nil
}

func (a attachedShards) CloseAndPurge(tenantID, db string) error { return a.Close(tenantID, db) }

func (a attachedShards) ListStarted() []server.StartedShard {
	var started []server.StartedShard
	for shard := range a {
		started = append(started, shard)
	}
	return started
}

func (a attachedShards) StartedAsObserver(string, string) bool { return false }

// ownPromoter is a Promoter of a program outside pkg/server: replica 1 leads
// every group and the membership is two maps.
type ownPromoter struct {
	voters, observers map[uint64]string
}

func (p *ownPromoter) LeaderReplicaID(context.Context, uint64) (uint64, bool, error) {
	return 1, true, nil
}

func (p *ownPromoter) PromoteObserver(_ context.Context, _, replicaID uint64, raftAddr string) error {
	delete(p.observers, replicaID)
	p.voters[replicaID] = raftAddr
	return nil
}

func (p *ownPromoter) CommittedMembers(context.Context, uint64) (voters, observers map[uint64]string, err error) {
	return maps.Clone(p.voters), maps.Clone(p.observers), nil
}

func (p *ownPromoter) AddObserver(_ context.Context, _, replicaID uint64, raftAddr string) error {
	p.observers[replicaID] = raftAddr
	return nil
}

// TestNewTenantShardReconciler_PromoterOfAnotherPackage: a reconciler built
// outside pkg/server adds a group's placed replica through the Promoter it was
// given.
func TestNewTenantShardReconciler_PromoterOfAnotherPackage(t *testing.T) {
	ctx := context.Background()
	store, err := placement.NewStore(mapKV{})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := store.Put(ctx, &placement.Placement{
		TenantID: "acme", Database: "orders", ShardID: 1001, LeaderReplicaID: 1, RF: 2,
		Replicas: []placement.Replica{
			{NodeID: "n1", RaftAddr: "n1:1", ReplicaID: 1, State: placement.ReplicaStateActive},
			{NodeID: "n2", RaftAddr: "n2:1", ReplicaID: 2, State: placement.ReplicaStateObserver},
		},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	promoter := &ownPromoter{voters: map[uint64]string{1: "n1:1"}, observers: map[uint64]string{}}
	reconciler := server.NewTenantShardReconciler(store, attachedShards{}, "n1", nil, server.WithPromoter(promoter))

	reconciler.ReconcileOnce(ctx)
	if got := promoter.observers[2]; got != "n2:1" {
		t.Fatalf("observers after the leader's pass = %v, want replica 2 at n2:1", promoter.observers)
	}
}
