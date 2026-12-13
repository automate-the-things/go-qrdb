package server

import (
	"bytes"
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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
