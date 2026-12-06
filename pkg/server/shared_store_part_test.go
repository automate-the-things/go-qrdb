package server

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// sharedTenantKey returns a logical key under the tenant's first own prefix.
func sharedTenantKey(tenantID, suffix string) string {
	return string(TenantStorePrefixes(tenantID)[0]) + suffix
}

// logicalKeys maps the records' stored keys to their logical keys.
func logicalKeys(t *testing.T, kvs []service.ShardKeyValue) map[string]bool {
	t.Helper()
	out := make(map[string]bool)
	for _, kv := range kvs {
		if key, ok := mvcc.StoredSelectionKey(kv.Key); ok {
			out[string(key)] = true
		}
	}
	return out
}

func seedSharedStore(t *testing.T, stg storage.Storage, keys ...string) service.KVServicer {
	t.Helper()
	kv := kvOver(t, stg)
	for _, k := range keys {
		if err := kv.Put(context.Background(), k, []byte("v-"+k)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	return kv
}

func TestSharedStorePart_PinSeesTheStoreAtThePin(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	a, b, other := sharedTenantKey("t1", "a"), sharedTenantKey("t1", "b"), sharedTenantKey("t2", "a")
	kv := seedSharedStore(t, stg, a, other)
	part := sharedStorePart{store: stg, tenantID: "t1"}

	pinned0, err := part.PinExport(ctx, false)
	if err != nil {
		t.Fatalf("PinExport: %v", err)
	}
	pin, ok := pinned0.(*sharedStorePin)
	if !ok {
		t.Fatalf("PinExport returned %T, want *sharedStorePin", pinned0)
	}
	if err := kv.Put(ctx, b, []byte("after")); err != nil {
		t.Fatalf("Put after pin: %v", err)
	}

	pinned, err := pin.ReadPrefixes(ctx, TenantStorePrefixes("t1"))
	if err != nil {
		t.Fatalf("pin ReadPrefixes: %v", err)
	}
	got := logicalKeys(t, pinned)
	if !got[a] || got[b] || got[other] {
		t.Fatalf("pinned logical keys = %v; want %q only", got, a)
	}
	pinData, err := pin.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("pin ExportSnapshot: %v", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatalf("pin Close: %v", err)
	}

	live, err := part.ReadPrefixes(ctx, TenantStorePrefixes("t1"))
	if err != nil {
		t.Fatalf("ReadPrefixes: %v", err)
	}
	if got := logicalKeys(t, live); !got[a] || !got[b] || got[other] {
		t.Fatalf("live logical keys = %v; want %q and %q", got, a, b)
	}
	liveData, err := part.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if bytes.Equal(pinData, liveData) {
		t.Fatal("the pin's export equals the live export after a write past the pin")
	}

	// The pin's export imports into an empty store as exactly the pinned
	// records, and RevertImport takes them back out.
	dst := memory.NewStorage()
	restore := sharedStorePart{store: dst, tenantID: "t1", written: new([][]byte)}
	if err := restore.ImportSnapshot(ctx, pinData); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	if empty, err := restore.ScopeEmpty(ctx); err != nil || empty {
		t.Fatalf("ScopeEmpty after import = %v, %v; want false", empty, err)
	}
	imported, err := restore.ReadPrefixes(ctx, TenantStorePrefixes("t1"))
	if err != nil {
		t.Fatalf("ReadPrefixes of the import: %v", err)
	}
	if len(imported) != len(pinned) {
		t.Fatalf("imported %d records, pinned %d", len(imported), len(pinned))
	}
	if err := restore.RevertImport(ctx); err != nil {
		t.Fatalf("RevertImport: %v", err)
	}
	if empty, err := restore.ScopeEmpty(ctx); err != nil || !empty {
		t.Fatalf("ScopeEmpty after revert = %v, %v; want true", empty, err)
	}
	if len(*restore.written) != 0 {
		t.Fatalf("written after revert = %d keys, want none", len(*restore.written))
	}
	// Nothing written: a second revert changes nothing.
	if err := restore.RevertImport(ctx); err != nil {
		t.Fatalf("second RevertImport: %v", err)
	}
}

func TestSharedStorePart_ImportRefusesAnotherTenantsRecords(t *testing.T) {
	ctx := context.Background()
	src := memory.NewStorage()
	seedSharedStore(t, src, sharedTenantKey("t2", "a"))
	data, err := sharedStorePart{store: src, tenantID: "t2"}.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("t2 exported nothing")
	}
	dst := memory.NewStorage()
	written := new([][]byte)
	err = sharedStorePart{store: dst, tenantID: "t1", written: written}.ImportSnapshot(ctx, data)
	if err == nil || !strings.Contains(err.Error(), "outside the tenant's namespace") {
		t.Fatalf("ImportSnapshot of t2's records into t1 = %v; want an outside-namespace refusal", err)
	}
	if len(*written) != 0 {
		t.Fatalf("a refused import recorded %d written keys", len(*written))
	}
	if empty, err := (sharedStorePart{store: dst, tenantID: "t2"}).ScopeEmpty(ctx); err != nil || !empty {
		t.Fatalf("t2 scope in the destination = %v, %v; want empty (nothing committed)", empty, err)
	}
}

func TestSharedStorePart_WriteKeysRefusals(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	part := sharedStorePart{store: stg, tenantID: "t1"}
	own := TenantStorePrefixes("t1")[0]
	for name, kvs := range map[string][]service.ShardKeyValue{
		"raw key":                 {{Key: []byte("not-a-selection-key"), Value: []byte("v")}},
		"own floor, no watermark": {{Key: mvcc.CompactionFloorKey(own), Value: []byte("1")}},
		"foreign floor":           {{Key: mvcc.CompactionFloorKey(TenantStorePrefixes("t2")[0]), Value: []byte("1")}},
	} {
		if err := part.WriteKeys(ctx, kvs); err == nil || !strings.Contains(err.Error(), "outside the tenant's namespace") {
			t.Fatalf("%s: WriteKeys = %v; want an outside-namespace refusal", name, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := part.WriteKeys(cancelled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("WriteKeys on a cancelled context = %v; want context.Canceled", err)
	}
	if empty, err := part.ScopeEmpty(ctx); err != nil || !empty {
		t.Fatalf("ScopeEmpty after refusals = %v, %v; want true", empty, err)
	}
}

func TestSharedStorePart_ImportRefusesATruncatedSnapshot(t *testing.T) {
	part := sharedStorePart{store: memory.NewStorage(), tenantID: "t1"}
	for name, data := range map[string][]byte{
		"key longer than the data": {5, 'a'},
		"value cut short":          {1, 'k', 4, 'v'},
		"bad uvarint":              {0x80},
	} {
		if err := part.ImportSnapshot(context.Background(), data); !errors.Is(err, errSharedStoreRecord) {
			t.Fatalf("%s: ImportSnapshot = %v; want errSharedStoreRecord", name, err)
		}
	}
}

func TestSharedStorePart_CancelledReadsAndCatalogScope(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	seedSharedStore(t, stg, sharedTenantKey("t1", "a"))
	part := sharedStorePart{store: stg, tenantID: "t1"}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := part.ReadPrefixes(cancelled, TenantStorePrefixes("t1")); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadPrefixes on a cancelled context = %v; want context.Canceled", err)
	}
	if _, err := part.ExportSnapshot(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("ExportSnapshot on a cancelled context = %v; want context.Canceled", err)
	}
	if _, err := part.ScopeEmpty(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("ScopeEmpty on a cancelled context = %v; want context.Canceled", err)
	}
	// A prefix tenant's part never reports its scope empty: its catalog
	// records sit in the shared store beside every other tenant's.
	empty, err := sharedStorePart{store: memory.NewStorage(), tenantID: "t1", catalog: true}.ScopeEmpty(ctx)
	if err != nil || empty {
		t.Fatalf("catalog part ScopeEmpty = %v, %v; want false", empty, err)
	}
}
