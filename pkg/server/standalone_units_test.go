package server

import (
	"context"
	"sort"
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
