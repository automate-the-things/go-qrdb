package server

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// memTenantCatalog is an in-memory tenant catalog. failRestore makes
// RestoreTenantRecord fail; the record is never written then.
type memTenantCatalog struct {
	mu          sync.Mutex
	records     map[string][]byte
	failRestore error
}

func newMemTenantCatalog() *memTenantCatalog {
	return &memTenantCatalog{records: map[string][]byte{}}
}

func (c *memTenantCatalog) TenantRecord(_ context.Context, id string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.records[id], nil
}

func (c *memTenantCatalog) RestoreTenantRecord(_ context.Context, id string, record []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failRestore != nil {
		return c.failRestore
	}
	if _, ok := c.records[id]; !ok {
		c.records[id] = append([]byte(nil), record...)
	}
	return nil
}

func (c *memTenantCatalog) RemoveTenantRecord(_ context.Context, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.records, id)
	return nil
}

func (c *memTenantCatalog) has(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.records[id]
	return ok
}

// captureBarrierTenant captures barrier tenant acme, whose database sales
// holds tenantKey in the node's shared system store, with its catalog
// record and (when databases is set) as a selection of those databases.
func captureBarrierTenant(t *testing.T, databases []string) (service.StandaloneUnitCapture, string) {
	t.Helper()
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	if _, err := srcReg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	if err := srcReg.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	cat := newMemTenantCatalog()
	cat.records["acme"] = []byte(`{"id":"acme"}`)
	src.AttachCatalog(cat)
	src.AttachDatabases(func(context.Context, string) ([]string, error) { return []string{"sales"}, nil })
	tenantKey := tenant.ComposeNamespace("acme", "sales") + "k"
	if err := kvOver(t, srcStore).Put(ctx, tenantKey, []byte("tenant-value")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{
		{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: databases},
	})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if len(capture.Units) != 1 || !capture.Units[0].Unit.SharedStore {
		t.Fatalf("captured %+v, want one shared-store tenant unit", capture.Units)
	}
	return capture.Units[0], tenantKey
}

// TestStandaloneRestore_BarrierTenantFailedCatalogLeavesNoSharedStoreRecords
// fails a barrier-isolated tenant's restore after its shared-store part
// committed (the catalog record is refused): the shared system store holds
// none of the restored records afterwards.
func TestStandaloneRestore_BarrierTenantFailedCatalogLeavesNoSharedStoreRecords(t *testing.T) {
	ctx := context.Background()
	unit, tenantKey := captureBarrierTenant(t, nil)

	dst, dstStore, _ := barrierTenantNode(t)
	cat := newMemTenantCatalog()
	cat.failRestore = errors.New("catalog refused")
	dst.AttachCatalog(cat)
	dst.AttachDatabases(func(context.Context, string) ([]string, error) { return nil, nil })
	err := dst.Provider("").RestoreUnit(ctx, unit.Unit, unit.Data)
	if err == nil {
		t.Fatal("RestoreUnit succeeded with a refusing catalog")
	}
	if got, gerr := kvOver(t, dstStore).Get(ctx, tenantKey); gerr == nil {
		t.Fatalf("the failed restore left shared-store record %q = %q", tenantKey, got)
	}
	if cat.has("acme") {
		t.Fatal("the failed restore left the tenant's catalog record")
	}
}

// TestStandaloneRestore_BarrierTenantFailedOpenLeavesNoResidue fails a
// barrier-isolated tenant's database restore after both its shared-store
// records and its TenantInfo are in (opening the restored database fails):
// neither the records nor the TenantInfo remain.
func TestStandaloneRestore_BarrierTenantFailedOpenLeavesNoResidue(t *testing.T) {
	ctx := context.Background()
	unit, tenantKey := captureBarrierTenant(t, []string{"sales"})

	dst, dstStore, _ := barrierTenantNode(t)
	cat := newMemTenantCatalog()
	dst.AttachCatalog(cat)
	dst.AttachDatabases(func(context.Context, string) ([]string, error) { return nil, nil })
	dst.AttachOpener(func(context.Context, string, string) error { return errors.New("open refused") })
	err := dst.Provider("").RestoreUnit(ctx, unit.Unit, unit.Data)
	if err == nil {
		t.Fatal("RestoreUnit succeeded with a refusing opener")
	}
	if got, gerr := kvOver(t, dstStore).Get(ctx, tenantKey); gerr == nil {
		t.Fatalf("the failed restore left shared-store record %q = %q", tenantKey, got)
	}
	if cat.has("acme") {
		t.Fatal("the failed restore left the tenant's TenantInfo in the catalog")
	}
}
