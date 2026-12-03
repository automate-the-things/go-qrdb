package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestStandaloneUnits_DatabaseSelectionCarriesItsVerifiableLogs backs up
// a system database whose verifiable log records sit in the system store's
// raw keyspace and restores it: the database's log records come back, and
// another database's stay behind.
func TestStandaloneUnits_DatabaseSelectionCarriesItsVerifiableLogs(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, "db1")
	logKey := []byte(vlog.LogTablePrefix + ns + "orders/d")
	otherLog := []byte(vlog.LogTablePrefix + tenant.ComposeNamespace(tenantid.System, "db2") + "orders/d")

	srcStore := memory.NewStorage()
	if err := kvOver(t, srcStore).Put(ctx, ns+"k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	for _, k := range [][]byte{logKey, otherLog} {
		if err := srcStore.Set(k, []byte(`{"log":"orders"}`)); err != nil {
			t.Fatalf("Set %q: %v", k, err)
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
	if v, err := dstStore.Get(logKey); err != nil || v == nil {
		t.Fatalf("the database's verifiable log record was not restored: %q, %v", v, err)
	}
	if v, _ := dstStore.Get(otherLog); v != nil {
		t.Fatal("another database's verifiable log record was restored")
	}
}

// TestDatabaseSelectionPrefixes_SelectBarrierLogRecords checks that a
// database's selection prefixes cover its verifiable log records as a
// barrier tenant's barrier stores them (BarrierLogKeyspace, hex), and no
// record of a database whose name extends it.
func TestDatabaseSelectionPrefixes_SelectBarrierLogRecords(t *testing.T) {
	stored := func(db string) []byte {
		key := vlog.LogTablePrefix + tenant.ComposeNamespace("acme", db) + "orders/e/\x00\x00\x00\x00\x00\x00\x00\x01"
		return []byte(service.BarrierLogKeyspace + "/" + hex.EncodeToString([]byte(key)))
	}
	covered := func(key []byte, prefixes [][]byte) bool {
		for _, p := range prefixes {
			if bytes.HasPrefix(key, p) {
				return true
			}
		}
		return false
	}
	prefixes := TenantDatabasePrefix("acme")("sales")
	if !covered(stored("sales"), prefixes) {
		t.Fatal("the selection of sales misses its barrier-stored log record")
	}
	if covered(stored("sales2"), prefixes) {
		t.Fatal("the selection of sales covers sales2's barrier-stored log record")
	}
}
