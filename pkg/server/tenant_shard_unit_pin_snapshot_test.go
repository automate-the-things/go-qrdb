package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A pinned export waits for its own snapshot. Another snapshot the shard
// prepares first (an automatic one) does not end the wait, so a write made
// once PinExport returned (the capture's fence released) is not in the
// exported snapshot.
func TestTenantShardUnit_PinExportWaitsForItsOwnSnapshot(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	svcs, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	if err := svcs.KV.Put(ctx, "pin/early", []byte("early-marker-6d1e")); err != nil {
		t.Fatalf("KV.Put early: %v", err)
	}
	th, err := hostReg.host(ctx, "acme")
	if err != nil {
		t.Fatalf("host acme: %v", err)
	}

	unit := NewTenantShardUnit(hostReg, "acme")
	unrelatedDone := make(chan error, 1)
	release := make(chan struct{})
	unit.beforeSnapshot = func() {
		// An unrelated snapshot prepares (and saves) before the export's
		// own snapshot is requested.
		_, err := service.NewHostShardSnapshotProvider(th.adapter).SnapshotShard(ctx, tenantHostShardID)
		unrelatedDone <- err
		<-release
	}

	type pinResult struct {
		pin service.StandaloneShardPin
		err error
	}
	pinned := make(chan pinResult, 1)
	go func() {
		p, err := unit.PinExport(ctx, true)
		pinned <- pinResult{p, err}
	}()
	if err := <-unrelatedDone; err != nil {
		t.Fatalf("unrelated snapshot: %v", err)
	}

	var res pinResult
	wrote := false
	select {
	case res = <-pinned:
		// The wait ended before the export's own snapshot: the fence
		// would now admit this write, and the export would take it.
		if err := svcs.KV.Put(ctx, "pin/late", []byte("late-marker-9b4c")); err != nil {
			t.Fatalf("KV.Put late: %v", err)
		}
		wrote = true
		close(release)
	case <-time.After(500 * time.Millisecond):
		close(release)
		res = <-pinned
	}
	if res.err != nil {
		t.Fatalf("PinExport: %v", res.err)
	}
	defer func() { _ = res.pin.Close() }()
	if !wrote {
		if err := svcs.KV.Put(ctx, "pin/late", []byte("late-marker-9b4c")); err != nil {
			t.Fatalf("KV.Put late: %v", err)
		}
	}
	snap, err := res.pin.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if !bytes.Contains(snap, []byte("early-marker-6d1e")) {
		t.Fatal("the export lacks the write made before the pin")
	}
	if bytes.Contains(snap, []byte("late-marker-9b4c")) {
		t.Fatal("the export holds a write made after PinExport returned")
	}
}
