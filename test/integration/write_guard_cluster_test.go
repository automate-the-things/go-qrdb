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

//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// switchedHost is a node whose feature gate the test turns on.
type switchedHost struct {
	*raftbackend.HostAdapter
	guardedWrites *atomic.Bool
}

var _ service.FeatureGatedHost = switchedHost{}

func (h switchedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f == featuregate.GuardedWrites && h.guardedWrites.Load()
}

// guardedShard is one shard with a voter on every node of a cluster.
type guardedShard struct {
	cluster *raftharness.Cluster
	id      uint64
	on      atomic.Bool
}

// verbs returns the guarded writes under test, through node i. Each would
// change the shard if it applied.
func (g *guardedShard) verbs(i int) map[string]func(context.Context) error {
	host := switchedHost{HostAdapter: raftbackend.New(g.cluster.Hosts[i]), guardedWrites: &g.on}
	kv, batch := service.NewKVService(host, g.id), service.NewBatchService(host, g.id)
	ops := []service.Op{
		{Type: service.OpPut, Key: []byte("batched"), Value: []byte("new")},
		{Type: service.OpDelete, Key: []byte("kept")},
	}
	return map[string]func(context.Context) error{
		"put":         func(ctx context.Context) error { return kv.Put(ctx, "kept", []byte("new")) },
		"put batched": func(ctx context.Context) error { return kv.PutWithMode(ctx, "kept", []byte("new"), writemode.Batched) },
		"delete":      func(ctx context.Context) error { return kv.Delete(ctx, "kept") },
		"batch": func(ctx context.Context) error {
			_, err := batch.Execute(ctx, ops)
			return err
		},
	}
}

// durableVerbs returns the same writes in WAL-durable mode, through node i.
func (g *guardedShard) durableVerbs(i int) map[string]func(context.Context) error {
	host := switchedHost{HostAdapter: raftbackend.New(g.cluster.Hosts[i]), guardedWrites: &g.on}
	kv, batch := service.NewKVService(host, g.id), service.NewBatchService(host, g.id)
	return map[string]func(context.Context) error{
		"put": func(ctx context.Context) error {
			return kv.PutWithMode(ctx, "kept", []byte("new"), writemode.WALDurable)
		},
		"delete": func(ctx context.Context) error { return kv.DeleteWithMode(ctx, "kept", writemode.WALDurable) },
		"batch": func(ctx context.Context) error {
			_, err := batch.ExecuteWithMode(ctx, []service.Op{{Type: service.OpDelete, Key: []byte("kept")}}, writemode.WALDurable)
			return err
		},
	}
}

// onLeader runs verb through each node in turn until one of them is the
// leader, and returns that node's answer.
func (g *guardedShard) onLeader(t *testing.T, ctx context.Context, verb string) error {
	t.Helper()
	for {
		for i := range g.cluster.Hosts {
			err := g.verbs(i)[verb](ctx)
			var elsewhere *service.NotLeaderError
			if !errors.As(err, &elsewhere) {
				return err
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: no node led shard %d: %v", verb, g.id, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// assertHolds fails unless every node reads exactly want from the shard.
func (g *guardedShard) assertHolds(t *testing.T, ctx context.Context, want map[string]string) {
	t.Helper()
	for i, h := range g.cluster.Hosts {
		read, err := h.SyncRead(ctx, g.id, &statemachine.PrefixQuery{})
		if err != nil {
			t.Fatalf("read node %d: %v", i+1, err)
		}
		data, ok := read.(map[string][]byte)
		if !ok {
			t.Fatalf("node %d answered %T, want its key-value pairs", i+1, read)
		}
		got := make(map[string]string, len(data))
		for k, v := range data {
			got[k] = string(v)
		}
		if !maps.Equal(got, want) {
			t.Fatalf("node %d holds %v, want %v", i+1, got, want)
		}
	}
}

// withGuard returns ctx carrying the condition that key holds value.
func withGuard(t *testing.T, ctx context.Context, key, value string) context.Context {
	t.Helper()
	g, err := service.NewWriteGuard(service.Compare{
		Key: []byte(key), Target: service.CompareValue, Result: service.CompareEqual, Value: []byte(value),
	})
	if err != nil {
		t.Fatalf("NewWriteGuard: %v", err)
	}
	return service.WithWriteGuard(ctx, g)
}

// A write condition is enforced or refused, on one node and on three: while
// guarded writes are off every node refuses it, once they are on the state
// machine decides it, and a refused put, delete or batch changes no replica.
func TestCluster_WriteGuardIsNeverDropped(t *testing.T) {
	for _, nodes := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d nodes", nodes), func(t *testing.T) {
			t.Parallel()
			testWriteGuardIsNeverDropped(t, nodes)
		})
	}
}

func testWriteGuardIsNeverDropped(t *testing.T, nodes int) {
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()

	g := &guardedShard{cluster: raftharness.NewCluster(t, nodes), id: 9003}
	voters := map[uint64]string{}
	for i, addr := range g.cluster.Addrs {
		voters[uint64(i+1)] = addr
	}
	for i, h := range g.cluster.Hosts {
		if err := h.StartShard(voters, false, g.cluster.CreateFn(), quicraftconfig.Config{
			ShardID: g.id, ReplicaID: uint64(i + 1), MemberIdentities: g.cluster.Identities,
		}); err != nil {
			t.Fatalf("StartShard(node %d): %v", i+1, err)
		}
	}
	g.cluster.WaitReadable(t, g.id, g.cluster.Hosts...)

	if err := g.onLeader(t, ctx, "put"); err != nil {
		t.Fatalf("unguarded put: %v", err)
	}
	seeded := map[string]string{"kept": "new"}
	g.assertHolds(t, ctx, seeded)

	holds, fails := withGuard(t, ctx, "kept", "new"), withGuard(t, ctx, "kept", "other")
	fence, err := service.DropFenceGuard("acme", "orders", "incarnation")
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}

	// Off: a condition is refused through every node, whether or not it holds.
	for i := range g.cluster.Hosts {
		for verb, write := range g.verbs(i) {
			for _, guarded := range []context.Context{holds, fails} {
				err := write(guarded)
				var inactive *featuregate.NotActivatedError
				if !errors.As(err, &inactive) || !errors.Is(err, service.ErrNotStored) {
					t.Fatalf("feature off, %s through node %d = %v (%T), want *featuregate.NotActivatedError, not stored", verb, i+1, err, err)
				}
			}
		}
	}
	g.assertHolds(t, ctx, seeded)

	// Off: a write with only the drop fence is still accepted, although the
	// fence's marker is absent.
	if err := g.onLeader(t, service.WithWriteGuard(ctx, fence), "put"); err != nil {
		t.Fatalf("feature off, put with only a drop fence: %v", err)
	}
	g.assertHolds(t, ctx, seeded)

	g.on.Store(true)

	for i := range g.cluster.Hosts {
		for verb, write := range g.durableVerbs(i) {
			err := write(holds)
			var unsupported *service.CapabilityUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("WAL-durable %s through node %d = %v (%T), want *service.CapabilityUnsupportedError", verb, i+1, err, err)
			}
		}
	}
	g.assertHolds(t, ctx, seeded)

	// On: the state machine refuses a condition that does not hold, names its
	// key, and answers a dropped database as dropped even beside it.
	for verb := range g.verbs(0) {
		err := g.onLeader(t, fails, verb)
		var refused *service.WriteGuardRefusedError
		if !errors.As(err, &refused) || refused.Key != "kept" || !errors.Is(err, kvstore.ErrNotApplied) {
			t.Fatalf("feature on, %s = %v (%T), want *service.WriteGuardRefusedError for kept, not applied", verb, err, err)
		}
		err = g.onLeader(t, service.WithWriteGuard(fails, fence), verb)
		var dropping *database.DroppingError
		if !errors.As(err, &dropping) || dropping.Name != "orders" {
			t.Fatalf("feature on, %s to a dropped database = %v (%T), want *database.DroppingError for orders", verb, err, err)
		}
	}
	g.assertHolds(t, ctx, seeded)

	// On: a condition that holds lets the write through, on every replica.
	if err := g.onLeader(t, holds, "batch"); err != nil {
		t.Fatalf("feature on, batch whose condition holds: %v", err)
	}
	g.assertHolds(t, ctx, map[string]string{"batched": "new"})
}
