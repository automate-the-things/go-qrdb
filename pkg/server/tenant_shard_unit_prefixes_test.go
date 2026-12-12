package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// shardLogicalKeys maps a shard part's stored keys to their logical keys.
func shardLogicalKeys(kvs []service.ShardKeyValue) map[string]bool {
	out := make(map[string]bool)
	for _, kv := range kvs {
		if key, ok := mvcc.StoredSelectionKey(kv.Key); ok {
			out[string(key)] = true
		}
	}
	return out
}

func TestTenantShardUnit_UnknownTenantRefusesPinsAndSelections(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	unit := NewTenantShardUnit(hostReg, "ghost")
	var the *TenantHostError
	if _, err := unit.PinExport(ctx, false); !errors.As(err, &the) {
		t.Fatalf("PinExport unknown tenant = %v; want *TenantHostError", err)
	}
	if _, err := unit.ReadPrefixes(ctx, [][]byte{[]byte("a")}); !errors.As(err, &the) {
		t.Fatalf("ReadPrefixes unknown tenant = %v; want *TenantHostError", err)
	}
	if err := unit.WriteKeys(ctx, nil); !errors.As(err, &the) {
		t.Fatalf("WriteKeys unknown tenant = %v; want *TenantHostError", err)
	}
	// An empty prefix selects every database: it is refused before the
	// tenant is resolved.
	if _, err := unit.ReadPrefixes(ctx, [][]byte{[]byte("a"), nil}); !errors.Is(err, errEmptyDatabasePrefix) {
		t.Fatalf("ReadPrefixes with an empty prefix = %v; want errEmptyDatabasePrefix", err)
	}
}

func TestTenantShardUnit_ReadPrefixesSelectsAndWriteKeysRestores(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	registerVolumeTenant(t, reg, "fresh")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	for _, k := range []string{"sel/a", "sel/b", "other/a"} {
		if err := src.KV.Put(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatalf("KV.Put %s: %v", k, err)
		}
	}
	unit := NewTenantShardUnit(hostReg, "acme")
	sel := [][]byte{[]byte("sel/")}

	kvs, err := unit.ReadPrefixes(ctx, sel)
	if err != nil {
		t.Fatalf("ReadPrefixes: %v", err)
	}
	got := shardLogicalKeys(kvs)
	if !got["sel/a"] || !got["sel/b"] || got["other/a"] {
		t.Fatalf("selected logical keys = %v; want sel/a and sel/b only", got)
	}

	// A pin taken without a snapshot reads the same selection, refuses a
	// snapshot export, and refuses an empty prefix.
	pinned, err := unit.PinExport(ctx, false)
	if err != nil {
		t.Fatalf("PinExport: %v", err)
	}
	pin, ok := pinned.(*tenantShardPin)
	if !ok {
		t.Fatalf("PinExport returned %T, want *tenantShardPin", pinned)
	}
	pinnedKVs, err := pin.ReadPrefixes(ctx, sel)
	if err != nil {
		t.Fatalf("pin ReadPrefixes: %v", err)
	}
	if pg := shardLogicalKeys(pinnedKVs); len(pg) != len(got) || !pg["sel/a"] || !pg["sel/b"] {
		t.Fatalf("pinned logical keys = %v; want %v", pg, got)
	}
	if _, err := pin.ReadPrefixes(ctx, [][]byte{nil}); !errors.Is(err, errEmptyDatabasePrefix) {
		t.Fatalf("pin ReadPrefixes with an empty prefix = %v; want errEmptyDatabasePrefix", err)
	}
	if _, err := pin.ExportSnapshot(ctx); !errors.Is(err, errTenantShardNoPinnedSnapshot) {
		t.Fatalf("pin ExportSnapshot without a snapshot = %v; want errTenantShardNoPinnedSnapshot", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatalf("pin Close: %v", err)
	}

	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	if err := NewTenantShardUnit(hostReg, "fresh").WriteKeys(ctx, kvs); err != nil {
		t.Fatalf("WriteKeys: %v", err)
	}
	for _, k := range []string{"sel/a", "sel/b"} {
		v, err := getWhenReadable(ctx, t, dst.KV.Get, k)
		if err != nil || string(v) != "v-"+k {
			t.Fatalf("fresh KV.Get %s after WriteKeys = %q, %v; want v-%s", k, v, err, k)
		}
	}
	if v, err := dst.KV.Get(ctx, "other/a"); err == nil {
		t.Fatalf("an unselected key reached the restore: %q", v)
	}
}
