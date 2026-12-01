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

package main

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// adminShardMachine is what the admin factory's on-disk state machines
// expose to these tests: the raft disk interface and their own lessor.
type adminShardMachine interface {
	sm.DiskStateMachine
	Lessor() *lease.Lessor
}

// newAdminShardFlags builds a raft node's flags the way the daemon does: the
// system shard's factory over the node lessor lr, and the admin factory.
func newAdminShardFlags(t *testing.T, smType string, lr *lease.Lessor) *startFlags {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	f := &startFlags{smType: smType, dataDir: t.TempDir(), mode: capabilities.ModeRaft}
	createFn, err := buildSMCreateFunc(f, atrest.New(nil), lr, hub)
	if err != nil {
		t.Fatalf("buildSMCreateFunc(%s): %v", smType, err)
	}
	f.createFn = createFn
	adminCreateFn, err := buildAdminShardCreateFunc(f, atrest.New(nil), nil)
	if err != nil {
		t.Fatalf("buildAdminShardCreateFunc(%s): %v", smType, err)
	}
	f.adminCreateFn = adminCreateFn
	return f
}

// openAdminShard makes and opens the state machine of shardID with the
// factory adminShardDefaults hands the admin service.
func openAdminShard(t *testing.T, f *startFlags, shardID uint64) adminShardMachine {
	t.Helper()
	createFn, _ := adminShardDefaults(f)
	if createFn == nil {
		t.Fatal("adminShardDefaults returned no factory on a raft node")
	}
	machine, ok := createFn(shardID, 1).(adminShardMachine)
	if !ok {
		t.Fatalf("shard %d: the admin factory built no on-disk state machine with a lessor", shardID)
	}
	if _, err := machine.Open(context.Background(), t.TempDir(), make(chan struct{})); err != nil {
		t.Fatalf("shard %d: open: %v", shardID, err)
	}
	t.Cleanup(func() { _ = machine.Close(context.Background()) })
	return machine
}

// TestAdminShardDefaults_StartedShardKeepsSystemLeases: opening a shard the
// admin service starts restores that shard's lessor from its own storage.
// Lessor.Restore replaces the whole lease table, so had the new shard shared
// the system shard's lessor, its open would wipe the system shard's leases
// and key bindings (Codex 6138397986).
func TestAdminShardDefaults_StartedShardKeepsSystemLeases(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			lr := lease.NewLessor()
			f := newAdminShardFlags(t, smType, lr)
			l, err := lr.Grant(nopLeaseWriter{}, 30)
			if err != nil {
				t.Fatal(err)
			}
			if err := lr.Bind(nopLeaseWriter{}, []byte("k"), l.ID); err != nil {
				t.Fatal(err)
			}

			machine := openAdminShard(t, f, 7)
			if machine.Lessor() == lr {
				t.Error("the started shard shares the system shard's lessor")
			}
			if !lr.Has(l.ID) {
				t.Fatalf("starting shard 7 dropped the system shard's lease %d", l.ID)
			}
			if got := lr.LeaseOf([]byte("k")); got != l.ID {
				t.Fatalf("starting shard 7 dropped the system shard's binding: key k on lease %d, want %d", got, l.ID)
			}
		})
	}
}

// TestAdminShardDefaults_EachShardHasItsOwnLessor: two shards from the admin
// factory share no lessor with each other or with the system shard, so a
// lease granted on one is visible on neither the other nor the node lessor.
func TestAdminShardDefaults_EachShardHasItsOwnLessor(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			lr := lease.NewLessor()
			f := newAdminShardFlags(t, smType, lr)
			a := openAdminShard(t, f, 7)
			b := openAdminShard(t, f, 8)
			if a.Lessor() == nil || a.Lessor() == b.Lessor() {
				t.Fatal("two shards from the admin factory share one lessor, or have none")
			}

			l, err := a.Lessor().Grant(nopLeaseWriter{}, 30)
			if err != nil {
				t.Fatal(err)
			}
			got, err := a.Lookup(context.Background(), lease.LeasesQuery{})
			if err != nil || len(got.([]*lease.Lease)) != 1 {
				t.Fatalf("shard 7 does not read its own lessor: %v, %v", got, err)
			}
			got, err = b.Lookup(context.Background(), lease.LeasesQuery{})
			if err != nil {
				t.Fatal(err)
			}
			if leases := got.([]*lease.Lease); len(leases) != 0 {
				t.Fatalf("shard 8 sees shard 7's leases: %v", leases)
			}
			if lr.Has(l.ID) {
				t.Fatalf("the system shard's lessor sees shard 7's lease %d", l.ID)
			}
		})
	}
}

// TestAdminShardDefaults_StandaloneHasNone: a standalone node hands the admin
// service no factory and no shard config; its LocalBackend refuses StartShard.
func TestAdminShardDefaults_StandaloneHasNone(t *testing.T) {
	f := newAdminShardFlags(t, "pebble", lease.NewLessor())
	f.mode = capabilities.ModeStandalone
	createFn, cfg := adminShardDefaults(f)
	if createFn != nil || cfg.ShardID != 0 || cfg.ReplicaID != 0 {
		t.Fatalf("standalone adminShardDefaults = (%v, %+v); want none", createFn != nil, cfg)
	}
}
