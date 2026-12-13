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
		"no format byte":           {},
		"another format":           {2, 1, 'k', 1, 'v'},
		"key longer than the data": {sharedStorePartFormat, 5, 'a'},
		"value cut short":          {sharedStorePartFormat, 1, 'k', 4, 'v'},
		"bad uvarint":              {sharedStorePartFormat, 0x80},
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

// exportedRecords reads t1's records out of a fresh store seeded with one key.
func exportedRecords(t *testing.T) []service.ShardKeyValue {
	t.Helper()
	src := memory.NewStorage()
	seedSharedStore(t, src, sharedTenantKey("t1", "a"))
	kvs, err := sharedStorePart{store: src, tenantID: "t1"}.ReadPrefixes(context.Background(), TenantStorePrefixes("t1"))
	if err != nil || len(kvs) == 0 {
		t.Fatalf("ReadPrefixes of the source = %d records, %v", len(kvs), err)
	}
	return kvs
}

func TestSharedStorePart_WriteKeysWatermarkHooks(t *testing.T) {
	ctx := context.Background()
	kvs := exportedRecords(t)
	stageErr := errors.New("stage refused")
	reloadErr := errors.New("reload refused")

	// A Stage failure rolls the batch back: nothing is written.
	dst := memory.NewStorage()
	written := new([][]byte)
	part := sharedStorePart{store: dst, tenantID: "t1", written: written, watermark: &service.StandaloneStoreWatermark{
		Of:    func([]byte, []byte) (int64, bool) { return 7, true },
		Stage: func(storage.Storage, storage.Batch, int64) error { return stageErr },
	}}
	if err := part.WriteKeys(ctx, kvs); !errors.Is(err, stageErr) {
		t.Fatalf("WriteKeys with a failing Stage = %v; want %v", err, stageErr)
	}
	if empty, err := part.ScopeEmpty(ctx); err != nil || !empty || len(*written) != 0 {
		t.Fatalf("after a failed Stage: ScopeEmpty = %v, %v, written %d; want an empty scope", empty, err, len(*written))
	}

	// Stage sees the highest revision Of reports; a Reload failure after
	// the commit is returned, and the import takes its commit back (the
	// caller arms RevertImport only for an import that returned) and
	// reloads again over the store as it was.
	var staged int64
	reloads := 0
	part.watermark = &service.StandaloneStoreWatermark{
		Of:     func([]byte, []byte) (int64, bool) { return 7, true },
		Stage:  func(_ storage.Storage, _ storage.Batch, highest int64) error { staged = highest; return nil },
		Reload: func() error { reloads++; return reloadErr },
	}
	if err := part.WriteKeys(ctx, kvs); !errors.Is(err, reloadErr) {
		t.Fatalf("WriteKeys with a failing Reload = %v; want %v", err, reloadErr)
	}
	if staged != 7 {
		t.Fatalf("Stage saw highest revision %d, want 7", staged)
	}
	if reloads != 2 {
		t.Fatalf("reloads after the failed import = %d, want 2 (the import's and the one after its undo)", reloads)
	}
	if empty, err := part.ScopeEmpty(ctx); err != nil || !empty || len(*written) != 0 {
		t.Fatalf("after the failed reload: ScopeEmpty = %v, %v, written %d; want the commit taken back", empty, err, len(*written))
	}
	if err := part.RevertImport(ctx); err != nil || reloads != 2 {
		t.Fatalf("RevertImport = %v after %d reloads; want nothing left to revert", err, reloads)
	}
}

func TestSharedStorePart_FloorRecordsGoThroughStageFloor(t *testing.T) {
	ctx := context.Background()
	own := TenantStorePrefixes("t1")[0]
	floorKey := mvcc.CompactionFloorKey(own)
	floorErr := errors.New("floor refused")
	var stagedFloors [][]byte
	part := sharedStorePart{store: memory.NewStorage(), tenantID: "t1", watermark: &service.StandaloneStoreWatermark{
		StageFloor: func(_ storage.Storage, _ storage.Batch, key, _ []byte) (bool, error) {
			stagedFloors = append(stagedFloors, key)
			return true, nil
		},
	}}
	if err := part.WriteKeys(ctx, []service.ShardKeyValue{{Key: floorKey, Value: []byte("5")}}); err != nil {
		t.Fatalf("WriteKeys of the tenant's own floor: %v", err)
	}
	if len(stagedFloors) != 1 || !bytes.Equal(stagedFloors[0], floorKey) {
		t.Fatalf("StageFloor saw %q; want the one floor key", stagedFloors)
	}
	part.watermark.StageFloor = func(storage.Storage, storage.Batch, []byte, []byte) (bool, error) { return false, floorErr }
	if err := part.WriteKeys(ctx, []service.ShardKeyValue{{Key: floorKey, Value: []byte("5")}}); !errors.Is(err, floorErr) {
		t.Fatalf("WriteKeys with a failing StageFloor = %v; want %v", err, floorErr)
	}

	// Floors reports the floors covering the tenant's own selected
	// prefixes only; its failure fails the read.
	src := memory.NewStorage()
	seedSharedStore(t, src, sharedTenantKey("t1", "a"))
	var covered [][]byte
	reader := sharedStorePart{store: src, tenantID: "t1", watermark: &service.StandaloneStoreWatermark{
		Floors: func(_ storage.Reader, prefixes [][]byte, emit func(key, value []byte)) error {
			covered = prefixes
			emit(floorKey, []byte("5"))
			return nil
		},
	}}
	kvs, err := reader.ReadPrefixes(ctx, [][]byte{own, TenantStorePrefixes("t2")[0]})
	if err != nil {
		t.Fatalf("ReadPrefixes with Floors: %v", err)
	}
	if len(covered) != 1 || !bytes.Equal(covered[0], own) {
		t.Fatalf("Floors covered %q; want the tenant's own prefix only", covered)
	}
	if last := kvs[len(kvs)-1]; !bytes.Equal(last.Key, floorKey) {
		t.Fatalf("the emitted floor record is missing from the read: last key %q", last.Key)
	}
	reader.watermark.Floors = func(storage.Reader, [][]byte, func(key, value []byte)) error { return floorErr }
	if _, err := reader.ReadPrefixes(ctx, [][]byte{own}); !errors.Is(err, floorErr) {
		t.Fatalf("ReadPrefixes with a failing Floors = %v; want %v", err, floorErr)
	}
}
