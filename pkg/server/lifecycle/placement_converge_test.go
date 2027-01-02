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

package lifecycle

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// scanSignalKV is an empty placement table. Each scan of it is held until the
// scanning work's context ends, after it was announced on scanned.
type scanSignalKV struct {
	placement.KV
	scanned chan struct{}
}

func (k *scanSignalKV) Scan(ctx context.Context, _ string, _ func(string, []byte) error) error {
	select {
	case k.scanned <- struct{}{}:
	case <-ctx.Done():
	}
	<-ctx.Done()
	return ctx.Err()
}

type noNodes struct{}

func (noNodes) Nodes() []placement.NodeLoad { return nil }

// adminHostDouble is a node's Raft host for work that never reaches a group.
type adminHostDouble struct{ service.AdminHost }

// TestComposeRaftTenantCluster_RunsThePlacementConverger proves that a node
// with dedicated raft groups reads its placements for the converger from the
// moment it is composed until its work stops, and that a node without them
// does not.
func TestComposeRaftTenantCluster_RunsThePlacementConverger(t *testing.T) {
	compose := func(t *testing.T, dedicated bool) (*Node, *scanSignalKV) {
		t.Helper()
		kv := &scanSignalKV{scanned: make(chan struct{})}
		store, err := placement.NewStore(kv)
		if err != nil {
			t.Fatal(err)
		}
		scheduler, err := placement.NewScheduler(noNodes{})
		if err != nil {
			t.Fatal(err)
		}
		n := &Node{
			host: adminHostDouble{},
			Database: service.NewDatabaseService(nil,
				service.WithPlacementStore(store), service.WithPlacementScheduler(scheduler)),
		}
		ComposeRaftTenantCluster(RaftTenantClusterConfig{
			Services:      n,
			Host:          raftharness.NewCluster(t, 1).Hosts[0],
			DedicatedRaft: dedicated,
			RaftAddr:      "127.0.0.1:63001",
		})
		return n, kv
	}

	t.Run("dedicated groups", func(t *testing.T) {
		n, kv := compose(t, true)
		select {
		case <-kv.scanned:
		case <-time.After(30 * time.Second):
			t.Fatal("the composed node never read its placements")
		}
		stopped := make(chan struct{})
		go func() {
			n.StopWork()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(30 * time.Second):
			t.Fatal("the converger outlived the node's work")
		}
	})

	t.Run("no dedicated groups", func(t *testing.T) {
		n, kv := compose(t, false)
		// The first pass runs as soon as the converger starts; stopping the
		// work waits for whatever was started.
		time.AfterFunc(200*time.Millisecond, n.StopWork)
		select {
		case <-kv.scanned:
			t.Fatal("a node without dedicated groups read placements to converge")
		case <-time.After(400 * time.Millisecond):
		}
	})
}
