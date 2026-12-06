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

package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestRaftBackendFactory_PurgeHoldsOffARecreate drops a database's group and,
// while the purge is held after the key is forgotten, recreates the name on a
// new shard under the same directory. The recreate must not start until the
// purge has stopped the old shard and removed its directory: started inside
// the window, the purge's RemoveAll would delete the successor's files.
func TestRaftBackendFactory_PurgeHoldsOffARecreate(t *testing.T) {
	const tenantID, db = "rp", "app"
	const oldShard, newShard = uint64(1191), uint64(1192)
	host, _ := newSharedTestHost(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src, volTestLogger())
	t.Cleanup(func() { _ = f.CloseAll() })

	ctx := context.Background()
	dataRoot, _ := registerVolumeTenant(t, reg, tenantID)
	src.add(tenantID, db, oldShard, dataRoot)
	svcs, err := f.Services(ctx, tenantID, db)
	if err != nil {
		t.Fatalf("Services(old): %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("Put(old): %v", err)
	}

	// The recreate is attempted inside the purge window. Held off, it
	// reports its wait and finishes once the purge is done; let through, it
	// starts the successor's group before the purge removes the directory.
	type result struct {
		svcs *DatabaseServices
		err  error
	}
	recreated := make(chan result, 1)
	waited := make(chan struct{})
	f.purgeWaitHook = func(raftShardKey) { close(waited) }
	f.purgeHook = func(key raftShardKey) {
		if key != (raftShardKey{tenantID: tenantID, database: db}) {
			return
		}
		src.add(tenantID, db, newShard, dataRoot)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s, err := f.Services(ctx, tenantID, db)
			recreated <- result{svcs: s, err: err}
		}()
		select {
		case <-waited:
		case <-done:
		}
	}
	if err := f.CloseAndPurge(tenantID, db, oldShard); err != nil {
		t.Fatalf("CloseAndPurge: %v", err)
	}
	r := <-recreated
	if r.err != nil {
		t.Fatalf("Services(new): %v", r.err)
	}
	svcs = r.svcs
	if err := svcs.KV.Put(ctx, "k", []byte("new")); err != nil {
		t.Fatalf("Put(new): %v", err)
	}
	successorDir := filepath.Join(dataRoot, "databases", db)
	if _, err := os.Stat(successorDir); err != nil {
		t.Fatalf("the successor's directory %q is gone after the purge: %v", successorDir, err)
	}
	f.mu.Lock()
	rs := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	_, purging := f.purging[raftShardKey{tenantID: tenantID, database: db}]
	f.mu.Unlock()
	if rs == nil || rs.shardID != newShard {
		t.Fatalf("cached shard = %+v, want the successor shard %d", rs, newShard)
	}
	if purging {
		t.Fatal("the purge reservation outlived the purge")
	}
}

// TestRaftBackendFactory_PurgeRemovesTheReplicasLogData purges a started
// group and reads the host's LogDB: the replica's log entries, hard state
// and bootstrap record must be gone, not only its directory. They live in the
// node's shared WAL, outside the directory a purge removes.
func TestRaftBackendFactory_PurgeRemovesTheReplicasLogData(t *testing.T) {
	const tenantID, db = "rl", "app"
	const shardID = uint64(1193)
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })

	ctx := context.Background()
	dataRoot, _ := registerVolumeTenant(t, reg, tenantID)
	src.add(tenantID, db, shardID, dataRoot)
	svcs, err := f.Services(ctx, tenantID, db)
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	f.mu.Lock()
	replicaID := f.shards[raftShardKey{tenantID: tenantID, database: db}].replicaID
	f.mu.Unlock()
	if _, ok, err := mux.GetBootstrap(shardID, replicaID); err != nil || !ok {
		t.Fatalf("precondition: GetBootstrap = ok %v, err %v; want the started replica's bootstrap", ok, err)
	}
	if _, count, err := mux.EntryRange(shardID, replicaID); err != nil || count == 0 {
		t.Fatalf("precondition: EntryRange count %d, err %v; want the replica's entries", count, err)
	}

	if err := f.CloseAndPurge(tenantID, db, shardID); err != nil {
		t.Fatalf("CloseAndPurge: %v", err)
	}
	if _, ok, err := mux.GetBootstrap(shardID, replicaID); err == nil && ok {
		t.Fatal("the LogDB still holds the purged replica's bootstrap record")
	}
	if _, count, err := mux.EntryRange(shardID, replicaID); err == nil && count != 0 {
		t.Fatalf("the LogDB still holds %d entries of the purged replica", count)
	}
	infos, err := mux.ListNodeInfo()
	if err != nil {
		t.Fatalf("ListNodeInfo: %v", err)
	}
	for _, ni := range infos {
		if ni.ShardID == shardID && ni.ReplicaID == replicaID {
			t.Fatalf("the LogDB still lists the purged replica (shard %d, replica %d)", shardID, replicaID)
		}
	}
}

// A purge that stopped the shard and removed its log but failed to remove
// its data directory keeps a record of the shard, so a later purge of the
// same shard (a retried drop, or the reconciler's RetryFailedPurges)
// finishes the cleanup instead of finding nothing cached and reporting
// success over the leftover directory.
func TestRaftBackendFactory_FailedPurgeIsRetried(t *testing.T) {
	for _, viaReconciler := range []bool{false, true} {
		name := "retried-drop"
		if viaReconciler {
			name = "reconciler"
		}
		t.Run(name, func(t *testing.T) {
			const tenantID, db = "rl", "app"
			const shardID = uint64(1194)
			host, mux := newSharedTestHostWithMux(t)
			reg := newVolumePooledRegistry(t)
			src := newFakeRaftInfoSource()
			f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
				volTestLogger(), WithMultiplexLogDB(mux))
			t.Cleanup(func() { _ = f.CloseAll() })

			ctx := context.Background()
			dataRoot, _ := registerVolumeTenant(t, reg, tenantID)
			src.add(tenantID, db, shardID, dataRoot)
			svcs, err := f.Services(ctx, tenantID, db)
			if err != nil {
				t.Fatalf("Services: %v", err)
			}
			if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			f.mu.Lock()
			rs := f.shards[raftShardKey{tenantID: tenantID, database: db}]
			dir, replicaID := rs.dataDir, rs.replicaID
			f.mu.Unlock()

			parent := filepath.Dir(dir)
			if err := os.Chmod(parent, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })
			if err := f.CloseAndPurge(tenantID, db, shardID); err == nil {
				t.Fatal("CloseAndPurge with an unremovable data dir: err = nil, want the failure")
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatalf("precondition: the data dir after the failed purge: %v", err)
			}
			if _, ok, err := mux.GetBootstrap(shardID, replicaID); err == nil && ok {
				t.Fatal("the failed purge did not remove the replica's log before the directory")
			}
			if err := os.Chmod(parent, 0o700); err != nil {
				t.Fatal(err)
			}

			if viaReconciler {
				err = f.RetryFailedPurges()
			} else {
				err = f.CloseAndPurge(tenantID, db, shardID)
			}
			if err != nil {
				t.Fatalf("retried purge: %v", err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("the data dir after the retried purge: stat err = %v, want it removed", err)
			}
			f.mu.Lock()
			left := len(f.failedPurges)
			f.mu.Unlock()
			if left != 0 {
				t.Fatalf("%d failed purge records after a successful retry, want 0", left)
			}
		})
	}
}

// TestRaftBackendFactory_PurgeExplicitDataDir pins that a shard running in
// the explicit data_dir its catalog record names, outside the node group
// root and the volume pools, is purged (directory and log), while a shard
// whose resolved directory is outside both is refused before its log is
// removed, so the refusal leaves nothing half-purged.
func TestRaftBackendFactory_PurgeExplicitDataDir(t *testing.T) {
	const tenantID = "rl"
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux), WithNodeGroupRoot(t.TempDir()))
	t.Cleanup(func() { _ = f.CloseAll() })
	ctx := context.Background()
	registerVolumeTenant(t, reg, tenantID)

	start := func(db string, shardID uint64, explicit bool) (string, uint64) {
		t.Helper()
		root := filepath.Join(t.TempDir(), "operator")
		src.add(tenantID, db, shardID, root)
		dir := filepath.Join(root, "databases", db)
		svcs, err := f.Services(ctx, tenantID, db)
		if err != nil {
			t.Fatalf("Services(%s): %v", db, err)
		}
		if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
			t.Fatalf("Put(%s): %v", db, err)
		}
		f.mu.Lock()
		rs := f.shards[raftShardKey{tenantID: tenantID, database: db}]
		// The placement resolver marks a shard started in its record's
		// explicit data_dir (TestPlacementInfoSource_ExplicitDataDirFollowsIsolation).
		rs.explicitRoot = explicit
		replicaID := rs.replicaID
		f.mu.Unlock()
		return dir, replicaID
	}

	const explicitShard, plainShard = uint64(1291), uint64(1292)
	dir, replicaID := start("explicit", explicitShard, true)
	if err := f.CloseAndPurge(tenantID, "explicit", explicitShard); err != nil {
		t.Fatalf("CloseAndPurge(explicit data_dir): %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("explicit data_dir after the purge: stat err = %v, want it removed", err)
	}
	if _, ok, err := mux.GetBootstrap(explicitShard, replicaID); err == nil && ok {
		t.Fatal("the LogDB still holds the purged explicit shard's bootstrap record")
	}

	dir, replicaID = start("plain", plainShard, false)
	if err := f.CloseAndPurge(tenantID, "plain", plainShard); err == nil {
		t.Fatal("CloseAndPurge of a non-explicit shard outside the node's roots succeeded, want refused")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("refused shard's directory: %v, want it kept", err)
	}
	if _, ok, err := mux.GetBootstrap(plainShard, replicaID); err != nil || !ok {
		t.Fatalf("refused shard's bootstrap: ok %v, err %v; want its log kept", ok, err)
	}
}

// An explicit data_dir is the catalog record's path, so on a replica it can
// also hold another store: the purge removes only the shard's own entries
// and keeps the directory while anything else is in it.
func TestRaftBackendFactory_PurgeExplicitDataDirKeepsForeignEntries(t *testing.T) {
	const tenantID, db, shardID = "rl", "explicit", uint64(1293)
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux), WithNodeGroupRoot(t.TempDir()))
	t.Cleanup(func() { _ = f.CloseAll() })
	ctx := context.Background()
	registerVolumeTenant(t, reg, tenantID)

	root := filepath.Join(t.TempDir(), "operator")
	src.add(tenantID, db, shardID, root)
	dir := filepath.Join(root, "databases", db)
	svcs, err := f.Services(ctx, tenantID, db)
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	f.mu.Lock()
	f.shards[raftShardKey{tenantID: tenantID, database: db}].explicitRoot = true
	f.mu.Unlock()

	foreign := filepath.Join(dir, "pebble", "MANIFEST-000001")
	if err := os.MkdirAll(filepath.Dir(foreign), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(foreign, []byte("another store"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.CloseAndPurge(tenantID, db, shardID); err != nil {
		t.Fatalf("CloseAndPurge: %v", err)
	}
	if _, err := os.Stat(foreign); err != nil {
		t.Fatalf("foreign store entry after the purge: %v, want it kept", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "shard-1293")); !os.IsNotExist(err) {
		t.Fatalf("the shard's own store after the purge: stat err = %v, want it removed", err)
	}
}

// TestRaftBackendFactory_PurgeSharedWALShardKeepsWAL starts, on the real
// factory, a prefix tenant's group on the shared host WAL in an explicit
// data_dir, puts another store's `wal` beside it, and drops the group: the
// `wal` entry is not the shard's and survives, while the shard's own store is
// removed (go-qrdb#923 r7 P0).
func TestRaftBackendFactory_PurgeSharedWALShardKeepsWAL(t *testing.T) {
	const tenantID, db, shardID = "pt", "explicit", uint64(1294)
	host, mux := newSharedTestHostWithMux(t)
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux), WithNodeGroupRoot(t.TempDir()),
		WithTenantIsolation(isolationByTenant(map[string]tenant.IsolationType{tenantID: tenant.IsolationPrefix})))
	t.Cleanup(func() { _ = f.CloseAll() })
	ctx := context.Background()

	root := filepath.Join(t.TempDir(), "operator")
	src.add(tenantID, db, shardID, root)
	dir := filepath.Join(root, "databases", db)
	svcs, err := f.Services(ctx, tenantID, db)
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if mux.IsDedicated(shardID) {
		t.Fatalf("prefix tenant shard %d must be on the shared WAL", shardID)
	}
	f.mu.Lock()
	f.shards[raftShardKey{tenantID: tenantID, database: db}].explicitRoot = true
	f.mu.Unlock()

	sharedWAL := filepath.Join(dir, dedicatedWALSubdir, "000001.log")
	if err := os.MkdirAll(filepath.Dir(sharedWAL), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sharedWAL, []byte("another store's log"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.CloseAndPurge(tenantID, db, shardID); err != nil {
		t.Fatalf("CloseAndPurge: %v", err)
	}
	if _, err := os.Stat(sharedWAL); err != nil {
		t.Fatalf("shared WAL after the purge: %v, want it untouched", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "shard-1294")); !os.IsNotExist(err) {
		t.Fatalf("the shard's own store after the purge: stat err = %v, want it removed", err)
	}
}

func TestRaftBackendFactory_RequireExplicitShardDir(t *testing.T) {
	f := &RaftBackendFactory{nodeGroupRoot: t.TempDir()}
	const shardID = uint64(7)
	missing := filepath.Join(t.TempDir(), "missing")
	empty := t.TempDir()
	own := t.TempDir()
	if err := os.MkdirAll(filepath.Join(own, "shard-7"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(own, dedicatedWALSubdir), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{missing, empty, own} {
		if err := f.requireExplicitShardDir(dir, shardID, true); err != nil {
			t.Fatalf("requireExplicitShardDir(%s) = %v, want nil", dir, err)
		}
	}
	// On the shared host WAL the shard owns no `wal` entry: one there is
	// another store's.
	err := f.requireExplicitShardDir(own, shardID, false)
	if foreign, ok := errors.AsType[*ExplicitDataDirForeignError](err); !ok || foreign.Entry != dedicatedWALSubdir {
		t.Fatalf("shared-WAL shard over a wal entry: requireExplicitShardDir = %v, want *ExplicitDataDirForeignError for %q", err, dedicatedWALSubdir)
	}

	for name, entry := range map[string]string{"other shard": "shard-8", "pebble store": "pebble"} {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, entry), 0o700); err != nil {
			t.Fatal(err)
		}
		err := f.requireExplicitShardDir(dir, shardID, true)
		foreign, ok := errors.AsType[*ExplicitDataDirForeignError](err)
		if !ok || foreign.Entry != entry {
			t.Fatalf("%s: requireExplicitShardDir = %v, want *ExplicitDataDirForeignError for %q", name, err, entry)
		}
	}
	if err := f.requireExplicitShardDir("relative/dir", shardID, true); err == nil {
		t.Fatal("requireExplicitShardDir(relative path) = nil, want refused")
	}
	if err := f.requireExplicitShardDir(filepath.Dir(f.nodeGroupRoot), shardID, true); err == nil {
		t.Fatal("requireExplicitShardDir(ancestor of the node group root) = nil, want refused")
	}
}

// TestRaftBackendFactory_RequireExplicitPurgeable pins the paths an explicit
// data_dir purge refuses: empty, relative, unclean, the filesystem root, the
// node group root and its ancestors.
func TestRaftBackendFactory_RequireExplicitPurgeable(t *testing.T) {
	nodeDir := t.TempDir()
	f := &RaftBackendFactory{}
	WithNodeGroupRoot(nodeDir)(f)
	for _, dir := range []string{
		"", "/", "relative/db", nodeDir + "/../x", filepath.Join(nodeDir, "tenants"), nodeDir, filepath.Dir(nodeDir),
	} {
		if err := f.requireExplicitPurgeable(dir); err == nil {
			t.Errorf("requireExplicitPurgeable(%q) = nil, want refused", dir)
		}
	}
	for _, dir := range []string{"/srv/operator/orders", filepath.Join(nodeDir, "tenants", "rl", "custom")} {
		if err := f.requireExplicitPurgeable(dir); err != nil {
			t.Errorf("requireExplicitPurgeable(%q) = %v, want accepted", dir, err)
		}
	}
}
