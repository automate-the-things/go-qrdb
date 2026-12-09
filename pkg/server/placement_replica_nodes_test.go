package server

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// PlacementReplicaNodes lists the node of every replica the placement table
// records for a database, and nothing for a database it has no entry for or
// when there is no table at all.
func TestPlacementReplicaNodes(t *testing.T) {
	if got := PlacementReplicaNodes(nil)("rt", "orders"); got != nil {
		t.Fatalf("replica nodes without a placement table = %v, want nil", got)
	}

	store := newPlacementStore(t)
	nodes := PlacementReplicaNodes(store)
	if got := nodes("rt", "orders"); got != nil {
		t.Fatalf("replica nodes of a database with no placement = %v, want nil", got)
	}

	if err := store.Put(context.Background(), &placement.Placement{
		TenantID: "rt", Database: "orders", ShardID: 7777, RF: 2, LeaderReplicaID: 1,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: "node-a", RaftAddr: "node-a:1"},
			{ReplicaID: 2, NodeID: "node-b", RaftAddr: "node-b:1"},
		},
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got := nodes("rt", "orders")
	if len(got) != 2 || got[0] != "node-a" || got[1] != "node-b" {
		t.Fatalf("replica nodes = %v, want [node-a node-b]", got)
	}
	if got := nodes("other", "orders"); got != nil {
		t.Fatalf("replica nodes of another tenant's database = %v, want nil", got)
	}
}

// The refusal a volume or raft tenant's group root gets without a volume
// pool names the tenant and its isolation.
func TestRaftGroupVolumePoolRequiredError_NamesTheTenant(t *testing.T) {
	lookup := func(context.Context, string) (tenant.IsolationType, error) { return tenant.IsolationVolume, nil }
	_, err := IsolationRootResolver(lookup, t.TempDir(), nil)(context.Background(), "vol")
	var required *RaftGroupVolumePoolRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("root without a pool = %v, want *RaftGroupVolumePoolRequiredError", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, `tenant "vol"`) || !strings.Contains(msg, "need a volume pool") ||
		!strings.Contains(msg, string(tenant.IsolationVolume)) {
		t.Fatalf("error = %q, want the tenant, its isolation and the missing pool named", msg)
	}

	boom := errors.New("isolation unknown")
	failing := func(context.Context, string) (tenant.IsolationType, error) { return "", boom }
	if _, err := IsolationRootResolver(failing, t.TempDir(), nil)(context.Background(), "x"); !errors.Is(err, boom) {
		t.Fatalf("root of a tenant whose isolation cannot be read = %v, want %v", err, boom)
	}
	prefix := func(context.Context, string) (tenant.IsolationType, error) { return tenant.IsolationPrefix, nil }
	if _, err := IsolationRootResolver(prefix, "", nil)(context.Background(), "p"); err == nil {
		t.Fatal("root of a prefix tenant without a node data dir = nil error, want refused")
	}
}

// A replica's explicit data_dir holding an entry the shard does not own is
// refused, and the refusal names the directory, the entry and the shard.
func TestRequireExplicitShardDir_ForeignEntryIsNamed(t *testing.T) {
	f := &RaftBackendFactory{nodeGroupRoot: t.TempDir()}
	dir := filepath.Join(t.TempDir(), "explicit")
	if err := os.MkdirAll(filepath.Join(dir, "someone-else"), 0o700); err != nil {
		t.Fatal(err)
	}
	err := f.requireExplicitShardDir(dir, 42, true)
	var foreign *ExplicitDataDirForeignError
	if !errors.As(err, &foreign) || foreign.Entry != "someone-else" || foreign.ShardID != 42 || foreign.Dir != dir {
		t.Fatalf("requireExplicitShardDir(foreign entry) = %v, want *ExplicitDataDirForeignError", err)
	}
	if msg := err.Error(); !strings.Contains(msg, `"someone-else"`) || !strings.Contains(msg, "shard 42 does not own") {
		t.Fatalf("error = %q, want the entry and shard named", msg)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "someone-else")); statErr != nil {
		t.Fatalf("the foreign entry must be left alone: %v", statErr)
	}
}

// An explicit data_dir that cannot be listed is refused before the shard
// opens anything under it.
func TestRequireExplicitShardDir_UnlistableDirIsRefused(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	f := &RaftBackendFactory{nodeGroupRoot: t.TempDir()}
	dir := filepath.Join(t.TempDir(), "explicit")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	err := f.requireExplicitShardDir(dir, 42, true)
	if !errors.Is(err, fs.ErrPermission) || !strings.Contains(err.Error(), "inspect explicit raft data_dir") {
		t.Fatalf("requireExplicitShardDir(unlistable) = %v, want the permission error named", err)
	}
}

// purgeExplicitShardDir removes the shard's own entries and the directory
// once nothing else is left in it; another store's entry keeps the
// directory, and a directory already gone is already purged.
func TestPurgeExplicitShardDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "explicit")
	for _, e := range explicitShardEntries(9, true) {
		if err := os.MkdirAll(filepath.Join(dir, e, "x"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "other"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := purgeExplicitShardDir(dir, 9, true); err != nil {
		t.Fatalf("purge with another entry left: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "other" {
		t.Fatalf("after the purge the dir holds %v (%v); want only the other store's entry", entries, err)
	}

	if err := os.Remove(filepath.Join(dir, "other")); err != nil {
		t.Fatal(err)
	}
	if err := purgeExplicitShardDir(dir, 9, true); err != nil {
		t.Fatalf("purge of an emptied dir: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("an emptied explicit dir must be removed, stat = %v", err)
	}
	if err := purgeExplicitShardDir(dir, 9, true); err != nil {
		t.Fatalf("purge of a dir already gone = %v, want nil", err)
	}
}

func TestPurgeExplicitShardDir_PermissionErrorsFail(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	// The shard's own entry cannot be removed from a read-only directory.
	ro := filepath.Join(t.TempDir(), "ro")
	if err := os.MkdirAll(filepath.Join(ro, "shard-9", "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(ro, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(ro, 0o700) })
	if err := purgeExplicitShardDir(ro, 9, false); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("purge in a read-only dir = %v, want a permission error", err)
	}
	if _, err := os.Stat(filepath.Join(ro, "shard-9")); err != nil {
		t.Fatalf("the entry that could not be removed must still be there: %v", err)
	}

	// The directory cannot be listed once the shard's entries are gone.
	unlistable := filepath.Join(t.TempDir(), "unlistable")
	if err := os.Mkdir(unlistable, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(unlistable, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(unlistable, 0o700) })
	if err := purgeExplicitShardDir(unlistable, 9, false); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("purge of an unlistable dir = %v, want a permission error", err)
	}

	// An empty directory whose parent is read-only cannot itself be removed.
	parent := filepath.Join(t.TempDir(), "parent")
	empty := filepath.Join(parent, "empty")
	if err := os.MkdirAll(empty, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(parent, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })
	if err := purgeExplicitShardDir(empty, 9, false); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("purge of an empty dir under a read-only parent = %v, want a permission error", err)
	}
}

// evictAll evicts a dropped database from every bundle cache registered with
// it, closing each bundle's vector service, and leaves every other tenant's
// database cached. A database a cache never held is skipped.
func TestBundleEvictors_EvictAllEvictsFromEveryCache(t *testing.T) {
	dedicated := newDedicatedStoreServiceCache()
	materialized := newMaterializedServiceCache()
	var b bundleEvictors
	b.add(dedicated, materialized)

	acme := newEvictTestDatabase(t, "acme", "orders")
	dedicated.getOrBuild(acme)
	dedicatedVec := &closeRecordingVector{}
	dedicated.mu.Lock()
	dedicated.entries["orders"].svcs.Vector = dedicatedVec
	dedicated.mu.Unlock()

	materializedVec := &closeRecordingVector{}
	otherVec := &closeRecordingVector{}
	materialized.getOrBuild(acme, func() *DatabaseServices { return &DatabaseServices{Name: "orders", Vector: materializedVec} })
	materialized.getOrBuild(newEvictTestDatabase(t, "globex", "orders"),
		func() *DatabaseServices { return &DatabaseServices{Name: "orders", Vector: otherVec} })
	materialized.getOrBuild(newEvictTestDatabase(t, "acme", "bare"), func() *DatabaseServices { return nil })

	b.evictAll("acme", "orders")
	b.evictAll("acme", "never-cached")
	b.evictAll("acme", "bare")

	dedicated.mu.RLock()
	_, dedicatedKept := dedicated.entries["orders"]
	dedicated.mu.RUnlock()
	materialized.mu.RLock()
	_, acmeKept := materialized.entries["acme\x00orders"]
	_, bareKept := materialized.entries["acme\x00bare"]
	_, otherKept := materialized.entries["globex\x00orders"]
	materialized.mu.RUnlock()
	if dedicatedKept || acmeKept || bareKept {
		t.Fatalf("evicted database still cached: dedicated=%v materialized=%v bare=%v", dedicatedKept, acmeKept, bareKept)
	}
	if !dedicatedVec.closed || !materializedVec.closed {
		t.Fatalf("evicted bundles' vector services closed: dedicated=%v materialized=%v, want both", dedicatedVec.closed, materializedVec.closed)
	}
	if !otherKept || otherVec.closed {
		t.Fatalf("another tenant's database: cached=%v closed=%v, want cached and open", otherKept, otherVec.closed)
	}
}

// The catalog-derived raft info source answers no dedicated WAL and no
// state storage for a database it does not hold or holds without a raft
// configuration, and refuses the recorded data dir without a manager:
// "no record" there would read as the database being gone.
func TestManagerRaftInfoSource_LocalAnswers(t *testing.T) {
	none := &managerRaftInfoSource{}
	if wal, err := none.dedicatedWAL("owner", "mdb"); wal || err != nil {
		t.Fatalf("dedicatedWAL without a manager = %v, %v; want false, nil", wal, err)
	}
	if st, err := none.stateStorage("owner", "mdb"); st != "" || err != nil {
		t.Fatalf("stateStorage without a manager = %q, %v; want empty", st, err)
	}
	if _, ok, err := none.recordedDataDir(context.Background(), "owner", "mdb"); ok || !errors.Is(err, ErrRaftBackendUnavailable) {
		t.Fatalf("recordedDataDir without a manager = ok %v, %v; want ErrRaftBackendUnavailable", ok, err)
	}

	mgr := claimingManager(t, volTestLogger(), t.TempDir())
	ctx := tenant.WithTenantID(context.Background(), "owner")
	if _, err := mgr.CreateForTenant(ctx, database.DatabaseConfig{Name: "mdb", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	src := &managerRaftInfoSource{manager: mgr}
	if wal, err := src.dedicatedWAL("owner", "absent"); wal || err != nil {
		t.Fatalf("dedicatedWAL of an absent database = %v, %v; want false, nil", wal, err)
	}
	if wal, err := src.dedicatedWAL("owner", "mdb"); wal || err != nil {
		t.Fatalf("dedicatedWAL of a memory database = %v, %v; want false, nil", wal, err)
	}
	if st, err := src.stateStorage("owner", "absent"); st != "" || err != nil {
		t.Fatalf("stateStorage of an absent database = %q, %v; want empty", st, err)
	}
	if st, err := src.stateStorage("owner", "mdb"); st != "" || err != nil {
		t.Fatalf("stateStorage of a database without raft config = %q, %v; want empty", st, err)
	}
	if _, _, err := src.recordedDataDir(ctx, "owner", "mdb"); err != nil {
		t.Fatalf("recordedDataDir of a recorded database: %v", err)
	}
}
