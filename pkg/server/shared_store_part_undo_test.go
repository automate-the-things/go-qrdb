package server

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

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
