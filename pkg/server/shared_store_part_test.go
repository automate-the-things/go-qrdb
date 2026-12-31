package server

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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
		Of:    func([]byte, []byte) (int64, bool, error) { return 7, true, nil },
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
		Of:     func([]byte, []byte) (int64, bool, error) { return 7, true, nil },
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

// ownedNode is a node's shared store under an MVCC engine with a lessor,
// and the namespaced lease view of one database over it.
type ownedNode struct {
	stg  storage.Storage
	kv   service.MVCCKVServicer
	host *backend.LocalBackend
	ns   *namespacedLeaseService
}

func newOwnedNode(t *testing.T, ns string) *ownedNode {
	t.Helper()
	stg := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	kv := service.NewMVCCKVService(host, 1)
	return &ownedNode{stg: stg, kv: kv, host: host, ns: newNamespacedLeaseService(service.NewLeaseService(host, 1), kv, ns)}
}

// part is the node's shared store part of tenant t1; its import reloads the
// engine's revision counter and lessor, as a running node's does.
func (n *ownedNode) part() sharedStorePart {
	w := systemWatermark(nil, nil)
	w.Reload = func() error {
		if err := n.host.ReloadRevision(); err != nil {
			return err
		}
		return n.host.ReloadLeases()
	}
	return sharedStorePart{store: n.stg, tenantID: "t1", watermark: w}
}

// ownedLease returns the one lease the database's view owns whose keys
// include key.
func ownedLease(ctx context.Context, t *testing.T, n *ownedNode, key string) *lease.Lease {
	t.Helper()
	ls, err := n.ns.Leases(ctx)
	if err != nil {
		t.Fatalf("Leases: %v", err)
	}
	for _, l := range ls {
		if slices.ContainsFunc(l.Keys, func(k []byte) bool { return string(k) == key }) {
			return l
		}
	}
	return nil
}

// restoreOwned grants a lease through the database's view on a source,
// attaches key a to it, and imports the records read -- under prefixes,
// or the whole tenant when prefixes is nil -- into a target whose own
// leases of that database take the source's lease ids. It returns the
// target.
func restoreOwned(ctx context.Context, t *testing.T, prefixes [][]byte) *ownedNode {
	t.Helper()
	own := tenant.ComposeNamespace("t1", "sales")
	src := newOwnedNode(t, own)
	l, err := src.ns.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.kv.PutWithLease(ctx, own+"a", []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	var kvs []service.ShardKeyValue
	if prefixes == nil {
		data, err := src.part().ExportSnapshot(ctx)
		if err != nil {
			t.Fatalf("ExportSnapshot: %v", err)
		}
		dst := newOwnedNode(t, own)
		seedTarget(ctx, t, dst, own)
		if err := dst.part().ImportSnapshot(ctx, data); err != nil {
			t.Fatalf("ImportSnapshot: %v", err)
		}
		return dst
	}
	if kvs, err = src.part().ReadPrefixes(ctx, prefixes); err != nil {
		t.Fatalf("ReadPrefixes: %v", err)
	}
	dst := newOwnedNode(t, own)
	seedTarget(ctx, t, dst, own)
	if err := dst.part().WriteKeys(ctx, kvs); err != nil {
		t.Fatalf("WriteKeys: %v", err)
	}
	return dst
}

// seedTarget grants the target's own lease of the database, with the id
// the source's lease has, attached to key b.
func seedTarget(ctx context.Context, t *testing.T, dst *ownedNode, own string) {
	t.Helper()
	l, err := dst.ns.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if _, err := dst.kv.PutWithLease(ctx, own+"b", []byte("t"), l.ID); err != nil {
		t.Fatalf("PutWithLease on the target: %v", err)
	}
}

// checkOwned: the restored lease belongs to its database under its new id,
// the target's own lease of the source's id still does, and the database
// revoking the restored lease deletes its key.
func checkOwned(ctx context.Context, t *testing.T, dst *ownedNode) {
	t.Helper()
	own := tenant.ComposeNamespace("t1", "sales")
	restored := ownedLease(ctx, t, dst, "a")
	if restored == nil {
		t.Fatal("after the restore the database owns no lease of its restored key: the lease lost its ownership record")
	}
	if target := ownedLease(ctx, t, dst, "b"); target == nil || target.ID == restored.ID {
		t.Fatalf("the target's own lease of the database = %+v, want it owned beside the restored lease %d", target, restored.ID)
	}
	if err := dst.ns.Revoke(ctx, restored.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, err := dst.kv.GetRevision(ctx, own+"a"); err == nil {
		t.Fatal("the database revoked its restored lease and the key it holds is still there")
	}
	if _, err := dst.kv.GetRevision(ctx, own+"b"); err != nil {
		t.Fatalf("the target's own leased key after the revoke: %v", err)
	}
}

// TestSharedStorePart_RestoredLeaseKeepsItsOwner: a tenant restore carries
// each lease's ownership record and renames it to the id the lease takes on
// the target, so the lease still belongs to its database there (#1777).
func TestSharedStorePart_RestoredLeaseKeepsItsOwner(t *testing.T) {
	ctx := context.Background()
	checkOwned(ctx, t, restoreOwned(ctx, t, nil))
}

// TestSharedStorePart_SelectedLeaseKeepsItsOwner is the database selection:
// the selection's prefixes with the database's ownership-record prefix, as
// the backup provider reads a renaming shard's selection.
func TestSharedStorePart_SelectedLeaseKeepsItsOwner(t *testing.T) {
	ctx := context.Background()
	own := tenant.ComposeNamespace("t1", "sales")
	prefixes := DatabaseSelectionPrefixes(own)
	prefixes = append(prefixes, []byte(service.LeaseOwnerKeyPrefix+own))
	checkOwned(ctx, t, restoreOwned(ctx, t, prefixes))
}

// TestSharedStorePart_LeaseOwnerPrefixIsTheViews: the backup provider
// selects ownership records by the prefix the namespaced lease view writes.
func TestSharedStorePart_LeaseOwnerPrefixIsTheViews(t *testing.T) {
	if service.LeaseOwnerKeyPrefix != leaseOwnerKeyPrefix {
		t.Fatalf("service.LeaseOwnerKeyPrefix = %q, the view writes %q", service.LeaseOwnerKeyPrefix, leaseOwnerKeyPrefix)
	}
	var shard any = sharedStorePart{}
	if lo, ok := shard.(service.StandaloneShardLeaseOwners); !ok || !lo.RenamesLeaseOwners() {
		t.Fatal("the shared store part does not declare that it renames lease ownership records")
	}
}

// nodeRecords returns the node's lease table and compaction floor records
// in stg: the records a tenant import stages but does not own.
func nodeRecords(t *testing.T, stg storage.Storage) map[string]string {
	t.Helper()
	it := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	out := make(map[string]string)
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if _, floor := floorPrefix(it.Key()); floor || lease.IsTableKey(it.Key()) {
			out[string(it.Key())] = string(bytes.Clone(it.Value()))
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	return out
}

// TestSharedStorePart_RevertRestoresLeaseTableAndFloors: a barrier tenant's
// import changes the node's lease table (bindings, leases, the id sequence)
// and raises a floor; when a later tenant of the same restore fails, the
// revert puts every one of those records back at the value it held before,
// as it deletes the tenant's own records.
func TestSharedStorePart_RevertRestoresLeaseTableAndFloors(t *testing.T) {
	ctx := context.Background()
	own := tenant.ComposeNamespace("t1", "sales")
	key := own + "a"

	// The source: a leased key and a floor over the tenant's prefix above
	// the target's.
	src := memory.NewStorage()
	srcKV, srcLeases, _ := leasedOver(t, src)
	for i := 0; i < 8; i++ {
		if _, err := srcKV.PutWithLease(ctx, own+"pad", []byte("p"), 0); err != nil {
			t.Fatalf("Put pad: %v", err)
		}
	}
	writeAndCompact(ctx, t, srcKV, own, own+"b")
	l, err := srcLeases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := srcKV.PutWithLease(ctx, key, []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	data, err := sharedStorePart{store: src, tenantID: "t1", watermark: systemWatermark(nil, nil)}.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}

	// The target: the same key bound to a lease of its own, and a lower
	// floor over the prefix.
	dst := memory.NewStorage()
	dstKV, dstLeases, _ := leasedOver(t, dst)
	writeAndCompact(ctx, t, dstKV, own, own+"c")
	dl, err := dstLeases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if _, err := dstKV.PutWithLease(ctx, key, []byte("target"), dl.ID); err != nil {
		t.Fatalf("PutWithLease on the target: %v", err)
	}
	before := nodeRecords(t, dst)

	written := new([][]byte)
	part := sharedStorePart{store: dst, tenantID: "t1", watermark: systemWatermark(nil, nil), written: written}
	if err := part.ImportSnapshot(ctx, data); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	if imported := nodeRecords(t, dst); mapsEqual(imported, before) {
		t.Fatal("the import changed no lease table or floor record; the test proves nothing")
	}
	if err := part.RevertImport(ctx); err != nil {
		t.Fatalf("RevertImport: %v", err)
	}
	after := nodeRecords(t, dst)
	for k, v := range before {
		if got, ok := after[k]; !ok || got != v {
			t.Errorf("record %q after the revert = %q (held %v), want its prior %q", k, got, ok, v)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			t.Errorf("record %q the import staged is left after the revert", k)
		}
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// allRecords returns every record in stg but the revision counter, which
// an import only ever raises.
func allRecords(t *testing.T, stg storage.Storage) map[string]string {
	t.Helper()
	it := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	out := make(map[string]string)
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if bytes.Equal(it.Key(), mvcc.RevisionKey()) {
			continue
		}
		out[string(bytes.Clone(it.Key()))] = string(bytes.Clone(it.Value()))
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterate: %v", err)
	}
	return out
}

// undoFixture exports a tenant's leased, compacted records from one store
// and returns them with a target store that holds leases and a floor of
// its own, so an import into it stages node records as well as the
// tenant's.
func undoFixture(t *testing.T) (data []byte, dst storage.Storage) {
	t.Helper()
	ctx := context.Background()
	own := tenant.ComposeNamespace("t1", "sales")
	src := memory.NewStorage()
	srcKV, srcLeases, _ := leasedOver(t, src)
	writeAndCompact(ctx, t, srcKV, own, own+"b")
	l, err := srcLeases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := srcKV.PutWithLease(ctx, own+"a", []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	data, err = sharedStorePart{store: src, tenantID: "t1", watermark: systemWatermark(nil, nil)}.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	dst = memory.NewStorage()
	dstKV, dstLeases, _ := leasedOver(t, dst)
	other := tenant.ComposeNamespace("t2", "app")
	writeAndCompact(ctx, t, dstKV, other, other+"c")
	if _, err := dstLeases.Grant(ctx, 600); err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	return data, dst
}

// TestSharedStorePart_ReloadFailureTakesTheCommitBack: the engine cannot
// take up the imported counter. The caller never arms RevertImport for an
// import that returned an error, so the import takes its own commit back:
// the store holds what it held before, and a later restore of the tenant
// does not find its target occupied.
func TestSharedStorePart_ReloadFailureTakesTheCommitBack(t *testing.T) {
	ctx := context.Background()
	data, dst := undoFixture(t)
	before := allRecords(t, dst)
	errReload := errors.New("reload refused")
	w := *systemWatermark(nil, nil)
	fail := true
	w.Reload = func() error {
		if fail {
			fail = false
			return errReload
		}
		return nil
	}
	written := new([][]byte)
	err := sharedStorePart{store: dst, tenantID: "t1", watermark: &w, written: written}.ImportSnapshot(ctx, data)
	if !errors.Is(err, errReload) {
		t.Fatalf("ImportSnapshot = %v, want the reload error", err)
	}
	if len(*written) != 0 {
		t.Errorf("undo entries left after the import took itself back = %d, want none", len(*written))
	}
	after := allRecords(t, dst)
	for k, v := range before {
		if got, ok := after[k]; !ok || got != v {
			t.Errorf("record %q after the failed import = %q (held %v), want %q", k, got, ok, v)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			t.Errorf("record %q of the failed import is left in the store", k)
		}
	}
}

// TestSharedStorePart_RevertKeepsAConcurrentChange: the fence is released
// before the restore's last fallible steps, so a writer can change a node
// record the import staged (a lease granted from the restored sequence)
// before the restore fails. The revert puts back every record still at its
// imported value and leaves the changed one as that writer left it.
func TestSharedStorePart_RevertKeepsAConcurrentChange(t *testing.T) {
	ctx := context.Background()
	data, dst := undoFixture(t)
	before := nodeRecords(t, dst)
	written := new([][]byte)
	part := sharedStorePart{store: dst, tenantID: "t1", watermark: systemWatermark(nil, nil), written: written}
	if err := part.ImportSnapshot(ctx, data); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	var changed string
	for k, v := range nodeRecords(t, dst) {
		if prior, ok := before[k]; ok && prior != v {
			changed = k
			break
		}
	}
	if changed == "" {
		t.Fatal("the import changed no node record the target already held; the test proves nothing")
	}
	const concurrent = "written after the fence released"
	if err := dst.Set([]byte(changed), []byte(concurrent)); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := part.RevertImport(ctx); err != nil {
		t.Fatalf("RevertImport: %v", err)
	}
	after := nodeRecords(t, dst)
	if got := after[changed]; got != concurrent {
		t.Errorf("record %q after the revert = %q, want the concurrent writer's %q", changed, got, concurrent)
	}
	for k, v := range before {
		if k == changed {
			continue
		}
		if got, ok := after[k]; !ok || got != v {
			t.Errorf("record %q after the revert = %q (held %v), want its prior %q", k, got, ok, v)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			t.Errorf("record %q the import staged is left after the revert", k)
		}
	}
}
