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

package sdk_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

func newMembershipClient(t *testing.T) *sdk.Client {
	t.Helper()
	return newMembershipClientOver(t, &mockAdminService{})
}

func newMembershipClientOver(t *testing.T, admin service.AdminServicer) *sdk.Client {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), admin)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}
	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return client
}

func TestClient_MembershipConstructors(t *testing.T) {
	client := newMembershipClient(t)
	defer client.Close()

	if client.NewMembershipStore() == nil {
		t.Fatal("NewMembershipStore returned nil")
	}
	if client.NewMembershipReconfigurer() == nil {
		t.Fatal("NewMembershipReconfigurer returned nil")
	}
	mgr, err := client.NewMembershipManager(cluster.Member{NodeID: 1, Address: "10.0.0.1:5000"}, 0, cluster.MembershipConfig{})
	if err != nil {
		t.Fatalf("NewMembershipManager: %v", err)
	}
	if mgr == nil {
		t.Fatal("NewMembershipManager returned nil")
	}
}

func TestReconfigurer_AddRemoveMember(t *testing.T) {
	client := newMembershipClient(t)
	defer client.Close()
	r := client.NewMembershipReconfigurer()

	if err := r.AddMember(context.Background(), 0, 4, "10.0.0.4:5000"); err != nil {
		t.Fatalf("AddMember: %v", err)
	}
	if err := r.RemoveMember(context.Background(), 0, 4); err != nil {
		t.Fatalf("RemoveMember: %v", err)
	}
}

// votesOnSystemNodesAdmin answers as an admin service whose ledger records
// systemNode alone as a system node, and keeps what it was asked to change.
type votesOnSystemNodesAdmin struct {
	mockAdminService

	systemNode  uint64
	addErr      error
	observerErr error
	voters      []uint64
	observers   []uint64
	removed     []uint64
}

func (a *votesOnSystemNodesAdmin) AddMember(_ context.Context, shardID, replicaID uint64, _, _ string) error {
	if a.addErr != nil {
		return a.addErr
	}
	if replicaID != a.systemNode {
		return &service.NotSystemNodeError{ShardID: shardID, ReplicaID: replicaID}
	}
	a.voters = append(a.voters, replicaID)
	return nil
}

func (a *votesOnSystemNodesAdmin) AddObserverMember(_ context.Context, _, replicaID uint64, _, _ string) error {
	if a.observerErr != nil {
		return a.observerErr
	}
	a.observers = append(a.observers, replicaID)
	return nil
}

func (a *votesOnSystemNodesAdmin) RemoveMember(_ context.Context, _, replicaID uint64) error {
	a.removed = append(a.removed, replicaID)
	return nil
}

func TestReconfigurer_OtherNodeJoinsAsObserver(t *testing.T) {
	ctx := context.Background()
	admin := &votesOnSystemNodesAdmin{systemNode: 4}
	client := newMembershipClientOver(t, admin)
	defer client.Close()
	r := client.NewMembershipReconfigurer()

	if err := r.AddMember(ctx, 1, 4, "10.0.0.4:5000"); err != nil {
		t.Fatalf("AddMember of a system node: %v", err)
	}
	if err := r.AddMember(ctx, 1, 5, "10.0.0.5:5000"); err != nil {
		t.Fatalf("AddMember of another node: %v", err)
	}
	if !slices.Equal(admin.voters, []uint64{4}) || !slices.Equal(admin.observers, []uint64{5}) {
		t.Fatalf("voters %v, observers %v; want [4] and [5]", admin.voters, admin.observers)
	}

	// The manager removes a departed node only when IsMember reports it.
	present, err := r.IsMember(1, 5)
	if err != nil || !present {
		t.Fatalf("IsMember of the observer = (%v, %v), want (true, nil)", present, err)
	}
	if other, err := r.IsMember(2, 5); err != nil || other {
		t.Fatalf("IsMember in another shard = (%v, %v), want (false, nil)", other, err)
	}
	if err := r.RemoveMember(ctx, 1, 5); err != nil {
		t.Fatalf("RemoveMember: %v", err)
	}
	if !slices.Equal(admin.removed, []uint64{5}) {
		t.Fatalf("removed %v, want [5]", admin.removed)
	}
	if present, err := r.IsMember(1, 5); err != nil || present {
		t.Fatalf("IsMember after removal = (%v, %v), want (false, nil)", present, err)
	}
}

func TestReconfigurer_ObserverOnlyForTheMissingRecord(t *testing.T) {
	ctx := context.Background()
	errAdd := errors.New("no leader")
	admin := &votesOnSystemNodesAdmin{addErr: errAdd}
	client := newMembershipClientOver(t, admin)
	defer client.Close()
	r := client.NewMembershipReconfigurer()

	if err := r.AddMember(ctx, 1, 5, "10.0.0.5:5000"); !errors.Is(err, errAdd) {
		t.Fatalf("AddMember = %v, want %v", err, errAdd)
	}
	if len(admin.observers) != 0 {
		t.Fatalf("observers %v after another failure, want none", admin.observers)
	}

	errObserver := errors.New("observer refused")
	admin.addErr, admin.observerErr = nil, errObserver
	if err := r.AddMember(ctx, 1, 5, "10.0.0.5:5000"); !errors.Is(err, errObserver) {
		t.Fatalf("AddMember = %v, want %v", err, errObserver)
	}
	if present, err := r.IsMember(1, 5); err != nil || present {
		t.Fatalf("IsMember after a failed add = (%v, %v), want (false, nil)", present, err)
	}
}

func TestReconfigurer_Leader(t *testing.T) {
	client := newMembershipClient(t)
	defer client.Close()
	r := client.NewMembershipReconfigurer()

	leaderID, hasLeader, err := r.Leader(0)
	if err != nil {
		t.Fatalf("Leader: %v", err)
	}
	if !hasLeader || leaderID != 1 {
		t.Fatalf("Leader() = (%d, %v), want (1, true)", leaderID, hasLeader)
	}
}

func TestReconfigurer_IsMember(t *testing.T) {
	client := newMembershipClient(t)
	defer client.Close()
	r := client.NewMembershipReconfigurer()

	// mockAdminService.Peers reports shard 0 with replica 1.
	present, err := r.IsMember(0, 1)
	if err != nil {
		t.Fatalf("IsMember: %v", err)
	}
	if !present {
		t.Fatal("IsMember(0,1) = false, want true")
	}

	absent, err := r.IsMember(0, 99)
	if err != nil {
		t.Fatalf("IsMember: %v", err)
	}
	if absent {
		t.Fatal("IsMember(0,99) = true, want false")
	}

	wrongShard, err := r.IsMember(7, 1)
	if err != nil {
		t.Fatalf("IsMember: %v", err)
	}
	if wrongShard {
		t.Fatal("IsMember(7,1) = true, want false (unknown shard)")
	}
}
