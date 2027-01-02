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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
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
	return newAdminShardFlagsWithHub(t, smType, lr, hub)
}

// adminTestSystemShardID is the system shard ID the test flags carry.
const adminTestSystemShardID = 1

// newAdminShardFlagsWithHub is newAdminShardFlags over the node watch hub hub.
func newAdminShardFlagsWithHub(t *testing.T, smType string, lr *lease.Lessor, hub *watch.Hub) *startFlags {
	t.Helper()
	f := &startFlags{Config: qrdbconfig.Config{Mode: capabilities.ModeRaft, Raft: qrdbconfig.RaftConfig{SMType: smType, DataDir: t.TempDir(), ShardID: adminTestSystemShardID, ReplicaID: 1}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
	createFn, err := buildSMCreateFunc(f, atrest.New(nil), lr, hub)
	if err != nil {
		t.Fatalf("buildSMCreateFunc(%s): %v", smType, err)
	}
	f.createFn = createFn
	adminCreateFn, err := buildAdminShardCreateFunc(f, atrest.New(nil), nil, buildShardConfig(f).ShardID, f.createFn)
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

// TestAdminShardDefaults_SystemShardKeepsSharedLessorAndHub: when the admin
// service restarts the daemon's own system shard (StopShard, then
// StartShard), the factory hands it the system shard's lessor and watch hub,
// so its leases reach the lessor the expiry loop sweeps and its writes reach
// the hub the WatchService reads (Codex 6140611478).
func TestAdminShardDefaults_SystemShardKeepsSharedLessorAndHub(t *testing.T) {
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			lr := lease.NewLessor()
			hub := watch.NewHub()
			t.Cleanup(hub.Close)
			f := newAdminShardFlagsWithHub(t, smType, lr, hub)

			machine := openAdminShard(t, f, adminTestSystemShardID)
			if machine.Lessor() != lr {
				t.Fatal("the restarted system shard has a lessor other than the node's")
			}
			l, err := machine.Lessor().Grant(nopLeaseWriter{}, 30)
			if err != nil {
				t.Fatal(err)
			}
			if !lr.Has(l.ID) {
				t.Fatalf("a lease granted on the restarted system shard (%d) is not in the node lessor", l.ID)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w, err := hub.Watch(ctx, "sys-key")
			if err != nil {
				t.Fatalf("Watch: %v", err)
			}
			defer func() { _ = w.Close() }()

			putCmd, err := kv.EncodePut([]byte("sys-key"), []byte("v"))
			if err != nil {
				t.Fatal(err)
			}
			results := make([]sm.Result, 1)
			if err := machine.Update(ctx, []sm.Entry{{Index: 1, Cmd: putCmd}}, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			select {
			case resp := <-w.Events():
				if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "sys-key" {
					t.Fatalf("watch on the node hub got %+v; want one put of sys-key", resp.Events)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("a write on the restarted system shard never reached the node watch hub")
			}
		})
	}
}

// TestAdminShardDefaults_SystemShardRestartAfterAdminShard: an admin
// StartShard of shard 7 followed by an admin StopShard plus StartShard of
// the system shard goes through one admin factory. The invariant: the
// admin-started shard never shares or restores over the system shard's
// lessor or hub, and the restarted system shard comes back on its own
// (the node's) lessor and hub, with the leases and bindings it had.
func TestAdminShardDefaults_SystemShardRestartAfterAdminShard(t *testing.T) {
	const sysTTL, adminTTL = 30, 77
	for _, smType := range []string{"pebble", "mvcc"} {
		t.Run(smType, func(t *testing.T) {
			lr := lease.NewLessor()
			hub := watch.NewHub()
			t.Cleanup(hub.Close)
			f := newAdminShardFlagsWithHub(t, smType, lr, hub)
			createFn, _ := adminShardDefaults(f)
			sysDir := t.TempDir()

			// The running system shard holds a lease with key k bound to it,
			// written through its own state machine to its own directory.
			first, ok := createFn(adminTestSystemShardID, 1).(adminShardMachine)
			if !ok {
				t.Fatal("the admin factory built no on-disk system shard with a lessor")
			}
			if _, err := first.Open(context.Background(), sysDir, make(chan struct{})); err != nil {
				t.Fatalf("system shard: open: %v", err)
			}
			sysLease := applyAdminShardCmd(t, first, 1, mustAdminCmd(t)(protocol.EncodeLeaseGrant(sysTTL))).Value
			applyAdminShardCmd(t, first, 2, mustAdminCmd(t)(protocol.EncodeMVCCPut([]byte("k"), []byte("v"), int64(sysLease))))
			if got := lr.LeaseOf([]byte("k")); got != int64(sysLease) {
				t.Fatalf("system shard: key k on lease %d, want %d", got, sysLease)
			}

			// Admin StartShard of shard 7, which grants a lease of its own.
			admin := openAdminShard(t, f, 7)
			if admin.Lessor() == nil || admin.Lessor() == lr {
				t.Fatal("admin shard 7 shares the system shard's lessor, or has none")
			}
			applyAdminShardCmd(t, admin, 1, mustAdminCmd(t)(protocol.EncodeLeaseGrant(adminTTL)))

			// Admin StopShard plus StartShard of the system shard.
			if err := first.Close(context.Background()); err != nil {
				t.Fatalf("system shard: close: %v", err)
			}
			sys, ok := createFn(adminTestSystemShardID, 1).(adminShardMachine)
			if !ok {
				t.Fatal("the admin factory built no on-disk system shard on restart")
			}
			if _, err := sys.Open(context.Background(), sysDir, make(chan struct{})); err != nil {
				t.Fatalf("system shard: reopen: %v", err)
			}
			t.Cleanup(func() { _ = sys.Close(context.Background()) })

			if sys.Lessor() != lr {
				t.Fatal("the system shard restarted after admin shard 7 has a lessor other than the node's")
			}
			if admin.Lessor() == lr {
				t.Fatal("restarting the system shard put admin shard 7 on the node lessor")
			}
			if got := lr.LeaseOf([]byte("k")); got != int64(sysLease) {
				t.Fatalf("the system shard restart lost its binding: key k on lease %d, want %d", got, sysLease)
			}
			sysLeases := adminShardLeases(t, sys)
			if len(sysLeases) != 1 || sysLeases[0].ID != int64(sysLease) || sysLeases[0].GrantedTTL != sysTTL {
				t.Fatalf("the restarted system shard lists %+v; want only its own lease %d (ttl %d), none of shard 7's", sysLeases, sysLease, sysTTL)
			}
			adminLeases := adminShardLeases(t, admin)
			if len(adminLeases) != 1 || adminLeases[0].GrantedTTL != adminTTL {
				t.Fatalf("admin shard 7 lists %+v after the system shard restart; want only its own lease (ttl %d)", adminLeases, adminTTL)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w, err := hub.Watch(ctx, "sys-key")
			if err != nil {
				t.Fatalf("Watch: %v", err)
			}
			defer func() { _ = w.Close() }()
			putCmd, err := kv.EncodePut([]byte("sys-key"), []byte("v"))
			if err != nil {
				t.Fatal(err)
			}
			results := make([]sm.Result, 1)
			if err := sys.Update(ctx, []sm.Entry{{Index: 3, Cmd: putCmd}}, results); err != nil {
				t.Fatalf("Update: %v", err)
			}
			select {
			case resp := <-w.Events():
				if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "sys-key" {
					t.Fatalf("watch on the node hub got %+v; want one put of sys-key", resp.Events)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("a write on the restarted system shard never reached the node watch hub")
			}
		})
	}
}

// mustAdminCmd fails the test when encoding a command fails.
func mustAdminCmd(t *testing.T) func([]byte, error) []byte {
	return func(cmd []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return cmd
	}
}

// applyAdminShardCmd applies one command at index on machine and fails the
// test on an apply error or an error result.
func applyAdminShardCmd(t *testing.T, machine adminShardMachine, index uint64, cmd []byte) sm.Result {
	t.Helper()
	results := make([]sm.Result, 1)
	if err := machine.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results); err != nil {
		t.Fatalf("Update(%d): %v", index, err)
	}
	if len(results[0].Data) != 0 {
		t.Fatalf("Update(%d): error result %q", index, results[0].Data)
	}
	return results[0]
}

// adminShardLeases lists the leases machine's state machine reads.
func adminShardLeases(t *testing.T, machine adminShardMachine) []*lease.Lease {
	t.Helper()
	got, err := machine.Lookup(context.Background(), lease.LeasesQuery{})
	if err != nil {
		t.Fatalf("Lookup(leases): %v", err)
	}
	return got.([]*lease.Lease)
}

// TestBuildAdminShardCreateFunc_RequiresSystemFactory: without the system
// shard's factory the admin factory is refused at startup, not on restart.
func TestBuildAdminShardCreateFunc_RequiresSystemFactory(t *testing.T) {
	f := &startFlags{Config: qrdbconfig.Config{Mode: capabilities.ModeRaft, Raft: qrdbconfig.RaftConfig{SMType: "pebble", DataDir: t.TempDir(), ShardID: adminTestSystemShardID}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
	if _, err := buildAdminShardCreateFunc(f, atrest.New(nil), nil, adminTestSystemShardID, nil); err == nil {
		t.Fatal("buildAdminShardCreateFunc accepted a nil system shard factory")
	}
}

// TestAdminShardDefaults_StandaloneHasNone: a standalone node hands the admin
// service no factory and no shard config; its LocalBackend refuses StartShard.
func TestAdminShardDefaults_StandaloneHasNone(t *testing.T) {
	f := newAdminShardFlags(t, "pebble", lease.NewLessor())
	f.Mode = capabilities.ModeStandalone
	createFn, cfg := adminShardDefaults(f)
	if createFn != nil || cfg.ShardID != 0 || cfg.ReplicaID != 0 {
		t.Fatalf("standalone adminShardDefaults = (%v, %+v); want none", createFn != nil, cfg)
	}
}
