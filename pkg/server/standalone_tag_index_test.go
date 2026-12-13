//go:build qrdb_ts

package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// A strict tenant's time-series points write their tag values into the
// global tag index, which has no tenant prefix. The operator-keyed system
// unit never carries that index; the tenant's restore rebuilds it from the
// points its unit brings back.
func TestStandaloneUnits_SystemUnitLeavesOutTheGlobalTagIndex(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	ts, err := timeseries.New(srcStore)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	metric := tenant.ComposeNamespace("acme", "sales") + "cpu"
	batch := srcStore.Batch()
	if err := ts.Write(batch, metric, 1, time.Unix(100, 0), map[string]string{"secret": "tenant-tag"}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	_ = batch.Close()
	tagKey := []byte(timeseries.KeyPrefixTagIndex + "secret:tenant-tag")
	if ok, err := srcStore.Exists(tagKey); err != nil || !ok {
		t.Fatalf("source tag index entry = %v, %v", ok, err)
	}

	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{
		{Kind: service.BackupUnitSystem},
		{Kind: service.BackupUnitTenant, TenantID: "acme"},
	})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	system, acme := capture.Units[0], capture.Units[1]
	if system.Unit.Kind != service.BackupUnitSystem {
		system, acme = acme, system
	}
	if bytes.Contains(system.Data, []byte("tenant-tag")) {
		t.Fatal("the system unit carries the strict tenant's tag value")
	}

	dst, dstStore, _ := barrierTenantNode(t)
	if err := dst.Provider("").RestoreUnit(ctx, system.Unit, system.Data); err != nil {
		t.Fatalf("RestoreUnit system: %v", err)
	}
	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit acme: %v", err)
	}
	if ok, err := dstStore.Exists(tagKey); err != nil || !ok {
		t.Fatalf("restored tag index entry = %v, %v; want it rebuilt from the tenant's points", ok, err)
	}
}
