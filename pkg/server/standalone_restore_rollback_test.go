package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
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
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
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

// acmeUnit is the restore unit for tenant "acme" carrying its catalog
// record, with the barrier posture autoUnseal.
func acmeUnit(autoUnseal bool) service.BackupUnit {
	rec := `{"id":"acme"}`
	if autoUnseal {
		rec = `{"id":"acme","barrier_auto_unseal":true}`
	}
	return service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Record: []byte(rec)}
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
	if posture := (*TenantPostureUnknownError)(nil); errors.As(err, &posture) {
		t.Fatalf("RestoreUnit refused the tenant's posture (%v) before reaching the failing step", err)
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
	if posture := (*TenantPostureUnknownError)(nil); errors.As(err, &posture) {
		t.Fatalf("RestoreUnit refused the tenant's posture (%v) before reaching the failing step", err)
	}
	if got, gerr := kvOver(t, dstStore).Get(ctx, tenantKey); gerr == nil {
		t.Fatalf("the failed restore left shared-store record %q = %q", tenantKey, got)
	}
	if cat.has("acme") {
		t.Fatal("the failed restore left the tenant's TenantInfo in the catalog")
	}
}

// racingCatalog registers a tenant on the target the first time the
// restore looks its id up in the catalog: a tenant created beside the
// restore, after its claim check and before it provisions the barrier.
type racingCatalog struct {
	*memTenantCatalog
	once sync.Once
	race func()
}

func (c *racingCatalog) TenantRecord(ctx context.Context, id string) ([]byte, error) {
	c.once.Do(c.race)
	return c.memTenantCatalog.TenantRecord(ctx, id)
}

// An online restore never takes over a tenant created concurrently under
// the id it is about to provision: it refuses, and the live tenant keeps
// its registration and its data root.
func TestStandaloneRestore_RefusesATenantCreatedBesideIt(t *testing.T) {
	ctx := context.Background()
	unit, _ := captureBarrierTenant(t, []string{"sales"})

	dst, _, dstReg := barrierTenantNode(t)
	var liveRoots []string
	cat := &racingCatalog{memTenantCatalog: newMemTenantCatalog(), race: func() {
		if _, err := dstReg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
			t.Errorf("concurrent RegisterBarrierTenant: %v", err)
			return
		}
		if err := dstReg.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
			t.Errorf("concurrent InitializeTenant: %v", err)
		}
		roots, err := dstReg.TenantDataRootCandidates(ctx, "acme")
		if err != nil {
			t.Errorf("TenantDataRootCandidates: %v", err)
		}
		liveRoots = roots
	}}
	dst.AttachCatalog(cat)
	dst.AttachDatabases(func(context.Context, string) ([]string, error) { return nil, nil })
	err := dst.Provider("").RestoreUnit(ctx, unit.Unit, unit.Data)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit beside a concurrent tenant creation = %v, want *service.RestoreTargetNotEmptyError", err)
	}
	tb, gerr := dstReg.GetTenant("acme")
	if gerr != nil || tb.IsSealed() {
		t.Fatalf("the concurrently created tenant after the refused restore = %v (err %v), want it registered and unsealed", tb, gerr)
	}
	for _, root := range liveRoots {
		if _, serr := os.Stat(root); serr != nil {
			t.Fatalf("the refused restore removed the live tenant's data root %s: %v", root, serr)
		}
	}
}

// recordRacingCatalog commits another tenant's record under the id just
// before the restore writes its own: a create of the same id (a prefix
// tenant, which provisions no barrier) that won the id after the
// restore's claim check.
type recordRacingCatalog struct {
	*memTenantCatalog
	other []byte
}

func (c *recordRacingCatalog) RestoreTenantRecord(ctx context.Context, id string, record []byte) error {
	c.mu.Lock()
	c.records[id] = append([]byte(nil), c.other...)
	c.mu.Unlock()
	return c.memTenantCatalog.RestoreTenantRecord(ctx, id, record)
}

// An online restore that created its tenant never hands its data to a
// tenant whose catalog record another create committed meanwhile: it
// refuses, takes back what it imported and provisioned, and leaves the
// other tenant's record as it was.
func TestStandaloneRestore_RefusesACatalogRecordCreatedBesideIt(t *testing.T) {
	ctx := context.Background()
	unit, tenantKey := captureBarrierTenant(t, nil)

	dst, dstStore, dstReg := barrierTenantNode(t)
	other := []byte(`{"id":"acme","name":"another acme"}`)
	cat := &recordRacingCatalog{memTenantCatalog: newMemTenantCatalog(), other: other}
	dst.AttachCatalog(cat)
	dst.AttachDatabases(func(context.Context, string) ([]string, error) { return nil, nil })
	err := dst.Provider("").RestoreUnit(ctx, unit.Unit, unit.Data)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit beside a concurrent catalog record = %v, want *service.RestoreTargetNotEmptyError", err)
	}
	if got, _ := cat.TenantRecord(ctx, "acme"); !bytes.Equal(got, other) {
		t.Fatalf("the other tenant's record after the refused restore = %q, want %q", got, other)
	}
	if got, gerr := kvOver(t, dstStore).Get(ctx, tenantKey); gerr == nil {
		t.Fatalf("the refused restore left shared-store record %q = %q", tenantKey, got)
	}
	if _, gerr := dstReg.GetTenant("acme"); gerr == nil {
		t.Fatal("the refused restore left the barrier it provisioned")
	}
}

// TestStandaloneTenantHooks_DiscardReleasesTheTenantFully creates a tenant
// as a restore does and discards it: the barrier is gone and the volume
// assignment (with its capacity reservation) is released, as DestroyTenant
// leaves them, so nothing of the failed restore's tenant remains.
func TestStandaloneTenantHooks_DiscardReleasesTheTenantFully(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hosts.CloseAll() })
	allocAny, ok := testVolumeAllocators.Load(reg)
	if !ok {
		t.Fatal("no allocator for the registry")
	}
	alloc := allocAny.(volume.Allocator)
	hooks := StandaloneTenantHooks(reg, hosts)

	if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := alloc.Resolve(ctx, "acme"); err != nil {
		t.Fatalf("Resolve after Create: %v", err)
	}
	if err := hooks.Discard(ctx, "acme"); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if _, err := reg.GetTenant("acme"); err == nil {
		t.Fatal("the discarded tenant's barrier is still registered")
	}
	var notFound *volume.AssignmentNotFoundError
	if _, err := alloc.Resolve(ctx, "acme"); !errors.As(err, &notFound) {
		t.Fatalf("Resolve after Discard = %v, want AssignmentNotFoundError (assignment and reservation released)", err)
	}
	// A tenant created again under the id starts clean.
	if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
		t.Fatalf("Create after Discard: %v", err)
	}
}

// TestStandaloneTenantHooks_FailedInitializeLeavesNoTenant creates a
// tenant over a data root that still holds the released tenant's data (its
// barrier was released from the registry, its assignment and data kept).
// Create refuses before any barrier opens there: the target is not empty.
// Nothing is registered and no home exists, and the surviving data keeps its
// assignment, so the refusal never orphans the volume it found.
func TestStandaloneTenantHooks_FailedInitializeLeavesNoTenant(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hosts.CloseAll() })
	allocAny, ok := testVolumeAllocators.Load(reg)
	if !ok {
		t.Fatal("no allocator for the registry")
	}
	alloc := allocAny.(volume.Allocator)
	hooks := StandaloneTenantHooks(reg, hosts)

	if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
		t.Fatalf("first Create: %v", err)
	}
	if err := reg.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	err := hooks.Create(ctx, acmeUnit(true))
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("Create over a data root holding data = %v, want RestoreTargetNotEmptyError", err)
	}
	var occupied *seal.TenantLocationOccupiedError
	if !errors.As(err, &occupied) {
		t.Fatalf("Create over a data root holding data = %v, want TenantLocationOccupiedError", err)
	}
	if _, err := reg.GetTenant("acme"); err == nil {
		t.Fatal("the refused tenant's barrier is registered")
	}
	if _, err := alloc.Resolve(ctx, "acme"); err != nil {
		t.Fatalf("Resolve after the refused Create = %v, want the surviving data's assignment kept", err)
	}
	if _, err := hooks.Home(ctx, "acme"); err == nil {
		t.Fatal("the failed tenant still has a home")
	}
}
