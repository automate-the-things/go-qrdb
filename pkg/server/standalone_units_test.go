package server

import (
	"context"
	"sort"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

type nopFencer struct{}

func (nopFencer) Fence(context.Context) (func(), error) { return func() {}, nil }

// kvOver is the KV service of an MVCC engine built over stg, the way the
// standalone node builds its system data plane over its system store.
func kvOver(t *testing.T, stg storage.Storage) service.KVServicer {
	t.Helper()
	eng, err := engine.NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return service.NewKVService(host, 1)
}

// TestStandaloneUnits_SystemDatabaseSelectionReadsMVCCKeys: the system
// store is the raw storage beneath the MVCC engine, whose records encode
// the logical key; a database selection captures and restores the data
// revisions and meta records of the selected database's keys, readable
// through an engine over the restored store, and nothing of another.
func TestStandaloneUnits_SystemDatabaseSelectionReadsMVCCKeys(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	kv := kvOver(t, srcStore)
	db1 := string(SystemDatabasePrefix("db1")[0])
	db2 := string(SystemDatabasePrefix("db2")[0])
	for _, put := range [][2]string{{db1 + "a", "a1"}, {db1 + "a", "a2"}, {db1 + "b", "b1"}, {db2 + "a", "other"}} {
		if err := kv.Put(ctx, put[0], []byte(put[1])); err != nil {
			t.Fatalf("Put %s: %v", put[0], err)
		}
	}
	src := NewStandaloneUnits([]string{"db1", "db2"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dstStore := memory.NewStorage()
	dst := NewStandaloneUnits([]string{"db1", "db2"})
	dst.AttachSystem(dstStore, nopFencer{})
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	restored := kvOver(t, dstStore)
	for key, want := range map[string]string{db1 + "a": "a2", db1 + "b": "b1"} {
		got, err := restored.Get(ctx, key)
		if err != nil || string(got) != want {
			t.Fatalf("Get %s = %q, %v; want %q", key, got, err, want)
		}
	}
	keys, err := restored.ListAll(ctx, db1)
	if err != nil {
		t.Fatalf("ListAll db1: %v", err)
	}
	sort.Strings(keys)
	if len(keys) != 2 || keys[0] != db1+"a" || keys[1] != db1+"b" {
		t.Fatalf("db1 keys = %q, want a and b", keys)
	}
	if got, err := restored.Get(ctx, db2+"a"); err == nil {
		t.Fatalf("db2's key was restored: %q", got)
	}
	if keys, err := restored.ListAll(ctx, db2); err != nil || len(keys) != 0 {
		t.Fatalf("db2 keys = %q, %v; want none", keys, err)
	}
}

// onFence is the system unit's real write fence (the node's LocalBackend)
// that runs fenced once the fence is held.
type onFence struct {
	host    *backend.LocalBackend
	once    sync.Once
	fenced  func()
	entered chan struct{}
}

func (f *onFence) Fence(ctx context.Context) (func(), error) {
	release, err := f.host.Fence(ctx)
	if err != nil {
		return nil, err
	}
	f.once.Do(func() {
		close(f.entered)
		f.fenced()
	})
	return release, nil
}

// TestStandaloneUnits_RestoreHoldsTheWriteFence pins Codex round 5 finding 3:
// a system-database write that starts while an online --database restore
// holds the system unit blocks on the node's write fence until the restore
// has committed its import, then lands after the restored data; the import
// never overwrites it.
func TestStandaloneUnits_RestoreHoldsTheWriteFence(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	srcKV := kvOver(t, srcStore)
	db1 := string(SystemDatabasePrefix("db1")[0])
	for _, put := range [][2]string{{db1 + "a", "a1"}, {db1 + "b", "b1"}} {
		if err := srcKV.Put(ctx, put[0], []byte(put[1])); err != nil {
			t.Fatalf("Put %s: %v", put[0], err)
		}
	}
	src := NewStandaloneUnits([]string{"db1"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dstStore := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(dstStore)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	dstKV := service.NewKVService(host, 1)
	type landed struct {
		err         error
		sawRestored bool
	}
	wrote := make(chan landed, 1)
	fence := &onFence{host: host, entered: make(chan struct{})}
	fence.fenced = func() {
		// The restore holds the fence and has not checked or imported yet.
		go func() {
			perr := dstKV.Put(ctx, db1+"live", []byte("live"))
			got, gerr := dstKV.Get(ctx, db1+"a")
			wrote <- landed{err: perr, sawRestored: gerr == nil && string(got) == "a1"}
		}()
	}
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, fence)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	select {
	case <-fence.entered:
	default:
		t.Fatal("the restore never took the write fence")
	}
	w := <-wrote
	if w.err != nil {
		t.Fatalf("concurrent Put: %v", w.err)
	}
	if !w.sawRestored {
		t.Fatal("the concurrent write landed before the restore committed its import")
	}
	for key, want := range map[string]string{db1 + "a": "a1", db1 + "b": "b1", db1 + "live": "live"} {
		got, err := dstKV.Get(ctx, key)
		if err != nil || string(got) != want {
			t.Fatalf("Get %s = %q, %v; want %q", key, got, err, want)
		}
	}
}

// persistedRevision reads the MVCC revision counter stored in stg.
func persistedRevision(t *testing.T, stg storage.Storage) int64 {
	t.Helper()
	val, err := stg.Get(mvcc.RevisionKey())
	if err != nil || val == nil {
		t.Fatalf("revision key = %v, %v", val, err)
	}
	rev, err := mvcc.DecodeRevision(val)
	if err != nil {
		t.Fatalf("DecodeRevision: %v", err)
	}
	return rev
}

func TestStandaloneUnits_DatabaseRestoreAdvancesTheRevisionWatermark(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	srcKV := kvOver(t, srcStore)
	db1 := string(SystemDatabasePrefix("db1")[0])
	for i := 0; i < 5; i++ {
		if err := srcKV.Put(ctx, db1+"a", []byte{byte('0' + i)}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	restoredTop := persistedRevision(t, srcStore)
	src := NewStandaloneUnits([]string{"db1"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	// The target engine runs with a counter below every restored record.
	dstStore := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(dstStore)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	dstKV := service.NewKVService(host, 1)
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, host)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	if got := persistedRevision(t, dstStore); got < restoredTop {
		t.Fatalf("persisted counter after restore = %d, want >= %d (a reopened engine would reissue restored revisions)", got, restoredTop)
	}
	if got, err := dstKV.Get(ctx, db1+"a"); err != nil || string(got) != "4" {
		t.Fatalf("Get restored = %q, %v", got, err)
	}
	if err := dstKV.Put(ctx, db1+"next", []byte("n")); err != nil {
		t.Fatalf("Put after restore: %v", err)
	}
	if got := persistedRevision(t, dstStore); got <= restoredTop {
		t.Fatalf("revision of the first write after restore = %d, want > %d", got, restoredTop)
	}
	if got, err := dstKV.Get(ctx, db1+"a"); err != nil || string(got) != "4" {
		t.Fatalf("Get restored after a new write = %q, %v", got, err)
	}
}

// A tenant registered after the boot restore began is one the restore
// creates, never an existing target tenant.
func TestStandaloneUnits_BeginBootRestoreRecordsPresentTenants(t *testing.T) {
	units := NewStandaloneUnits(nil)
	units.BeginBootRestore([]string{"acme"})
	if _, ok := units.restoring["acme"]; !ok {
		t.Fatal("a tenant present at the start was not recorded")
	}
	if _, ok := units.restoring["globex"]; ok {
		t.Fatal("an absent tenant was recorded as present")
	}
	units.EndBootRestore()
	if units.restoring != nil {
		t.Fatal("EndBootRestore kept the record")
	}
}
