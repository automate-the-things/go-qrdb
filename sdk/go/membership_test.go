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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

func newMembershipClient(t *testing.T) *sdk.Client {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), &mockAdminService{})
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
