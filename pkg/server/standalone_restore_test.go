package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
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

func (c *memTenantCatalog) RemoveTenantRecord(_ context.Context, id string, _ []byte) error {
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

// captureBarrierTenants captures one unit per barrier tenant ids holds,
// each with a record in its namespace.
func captureBarrierTenants(t *testing.T, ids ...string) map[string]service.StandaloneUnitCapture {
	t.Helper()
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	cat := newMemTenantCatalog()
	var units []service.BackupUnit
	for _, id := range ids {
		for k, v := range createAutoUnsealBarrierTenant(t, src, srcReg, id).records {
			cat.records[k] = v
		}
		if err := kvOver(t, srcStore).Put(ctx, tenant.ComposeNamespace(id, "sales")+"k", []byte(id)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		units = append(units, service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id})
	}
	src.AttachCatalog(cat)
	capture, err := src.Provider("").Capture(ctx, units)
	if err != nil || len(capture.Units) != len(ids) {
		t.Fatalf("Capture = %v, %v", capture, err)
	}
	out := map[string]service.StandaloneUnitCapture{}
	for _, u := range capture.Units {
		out[u.Unit.TenantID] = u
	}
	return out
}

// TestStandaloneUnits_RestoreClaimSeesMVCCRecords: a tenant id with records
// in the shared store written through the MVCC engine (encoded stored keys)
// and no catalog record or barrier is claimed: a restore creating that
// tenant is refused, and the live record is untouched (round-13 P1 #5).
func TestStandaloneUnits_RestoreClaimSeesMVCCRecords(t *testing.T) {
	ctx := context.Background()
	units := captureBarrierTenants(t, "globex")
	dst, dstStore, _ := barrierTenantNode(t)
	residual := tenant.ComposeNamespace("globex", "sales") + "residual"
	if err := kvOver(t, dstStore).Put(ctx, residual, []byte("live")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := dst.Provider("").RestoreUnit(ctx, units["globex"].Unit, units["globex"].Data); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit over residual MVCC records = %v, want *RestoreTargetNotEmptyError", err)
	}
	if got, err := kvOver(t, dstStore).Get(ctx, residual); err != nil || string(got) != "live" {
		t.Fatalf("residual record after the refused restore = %q, %v", got, err)
	}
}

// TestStandaloneUnits_PreflightRefusesAClaimedSecondTenant: a restore of two
// tenants the target does not hold, the second of whose ids the target
// claims, is refused by the preflight before either is created (round-13
// P1 #4).
func TestStandaloneUnits_PreflightRefusesAClaimedSecondTenant(t *testing.T) {
	ctx := context.Background()
	units := captureBarrierTenants(t, "acme", "globex")
	dst, dstStore, dstReg := barrierTenantNode(t)
	if err := kvOver(t, dstStore).Put(ctx, tenant.ComposeNamespace("globex", "sales")+"residual", []byte("live")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	selected := []service.BackupUnit{units["acme"].Unit, units["globex"].Unit}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := dst.Provider("").CheckRestoreTargets(ctx, selected, false); !errors.As(err, &notEmpty) || notEmpty.Unit != units["globex"].Unit.Name() {
		t.Fatalf("CheckRestoreTargets = %v, want globex's *RestoreTargetNotEmptyError", err)
	}
	if _, err := dstReg.GetTenant("acme"); err == nil {
		t.Fatal("the refused preflight created acme")
	}
	// An unclaimed pair passes the preflight.
	clean, _, _ := barrierTenantNode(t)
	if err := clean.Provider("").CheckRestoreTargets(ctx, selected, false); err != nil {
		t.Fatalf("CheckRestoreTargets on a clean target: %v", err)
	}
}

func tenantUnit(id string, record []byte) service.BackupUnit {
	return service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id, Record: record}
}

func refusedAsNotEmpty(err error) bool {
	var notEmpty *service.RestoreTargetNotEmptyError
	return errors.As(err, &notEmpty)
}

func TestStandaloneUnits_ClaimCheckDuringABootRestore(t *testing.T) {
	ctx := context.Background()
	rec := []byte(`{"id":"acme"}`)
	units := NewStandaloneUnits(nil)
	units.AttachSystem(memory.NewStorage(), nopFencer{})
	units.AttachCatalog(mapRecords{"acme": rec, "present": []byte(`{"id":"present"}`)})

	// Outside a boot restore a catalogued tenant is the target's own.
	if err := units.ClaimCheck(ctx, tenantUnit("acme", rec)); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck of a catalogued tenant = %v; want RestoreTargetNotEmptyError", err)
	}

	units.BeginBootRestore([]string{"present"})
	// The record the restore's system phase imported, identical to the
	// unit's, is the restore's own.
	if err := units.ClaimCheck(ctx, tenantUnit("acme", rec)); err != nil {
		t.Fatalf("ClaimCheck of a tenant the system phase imported = %v; want nil", err)
	}
	// A record that differs from the unit's is not the restore's.
	if err := units.ClaimCheck(ctx, tenantUnit("acme", []byte(`{"id":"acme","v":2}`))); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck with a differing record = %v; want RestoreTargetNotEmptyError", err)
	}
	// A tenant present when the restore began is the target's own.
	if err := units.ClaimCheck(ctx, tenantUnit("present", []byte(`{"id":"present"}`))); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck of a tenant present at the start = %v; want RestoreTargetNotEmptyError", err)
	}
	// An uncatalogued tenant with nothing in the shared store is free.
	if err := units.ClaimCheck(ctx, tenantUnit("fresh", nil)); err != nil {
		t.Fatalf("ClaimCheck of an unclaimed tenant = %v; want nil", err)
	}

	units.EndBootRestore()
	if err := units.ClaimCheck(ctx, tenantUnit("acme", rec)); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck after the boot restore ended = %v; want RestoreTargetNotEmptyError", err)
	}
}

func TestStandaloneUnits_ClaimCheckRefusesSharedStoreRecords(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	seedSharedStore(t, stg, sharedTenantKey("held", "k"))
	units := NewStandaloneUnits(nil)
	units.AttachSystem(stg, nopFencer{})
	units.AttachCatalog(mapRecords{})

	if err := units.ClaimCheck(ctx, tenantUnit("held", nil)); !refusedAsNotEmpty(err) {
		t.Fatalf("ClaimCheck of a tenant with shared-store records = %v; want RestoreTargetNotEmptyError", err)
	}
	if err := units.ClaimCheck(ctx, tenantUnit("other", nil)); err != nil {
		t.Fatalf("ClaimCheck of a tenant without records = %v; want nil", err)
	}
}

// TestStandaloneUnits_OnlineRestoreIntoAnEmptyExistingTenant: a strict
// tenant's unit opens only under its registered, unsealed barrier, so an
// online restore of it goes to a tenant the target already holds. Such a
// tenant with no record in its logical scope is an empty target: the
// restore brings its data back. One holding a record of its own (written
// through the MVCC engine, so stored under encoded keys) is still refused.
func TestStandaloneUnits_OnlineRestoreIntoAnEmptyExistingTenant(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	tenantKey := tenant.ComposeNamespace("acme", "sales") + "k"
	if err := kvOver(t, srcStore).Put(ctx, tenantKey, []byte("tenant-value")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "acme"}})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the acme unit", capture, err)
	}
	acme := capture.Units[0]

	// The target holds acme (its barrier, the key holder) and nothing of
	// its data.
	dst, dstStore, dstReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, dst, dstReg, "acme")
	if err := dst.Provider("").CheckRestoreTargets(ctx, []service.BackupUnit{acme.Unit}, false); err != nil {
		t.Fatalf("CheckRestoreTargets on an empty existing tenant: %v", err)
	}
	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit into an empty existing tenant: %v", err)
	}
	if got, err := kvOver(t, dstStore).Get(ctx, tenantKey); err != nil || string(got) != "tenant-value" {
		t.Fatalf("tenant key after the restore = %q, %v; want %q", got, err, "tenant-value")
	}

	// A target tenant holding a record of its own is not empty.
	busy, busyStore, busyReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, busy, busyReg, "acme")
	own := tenant.ComposeNamespace("acme", "sales") + "own"
	if err := kvOver(t, busyStore).Put(ctx, own, []byte("live")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var notEmpty *service.RestoreTargetNotEmptyError
	if err := busy.Provider("").CheckRestoreTargets(ctx, []service.BackupUnit{acme.Unit}, false); !errors.As(err, &notEmpty) {
		t.Fatalf("CheckRestoreTargets on a tenant with data = %v, want *RestoreTargetNotEmptyError", err)
	}
	if err := busy.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit into a tenant with data = %v, want *RestoreTargetNotEmptyError", err)
	}
	if got, err := kvOver(t, busyStore).Get(ctx, own); err != nil || string(got) != "live" {
		t.Fatalf("the refused restore touched the live record: %q, %v", got, err)
	}
	if _, err := kvOver(t, busyStore).Get(ctx, tenantKey); err == nil {
		t.Fatal("the refused restore imported a record")
	}
}

// A tenant volume that outlived the node's data directory sits at the pool
// location a fresh registration resolves to. A restore of that tenant onto
// the fresh node is refused as an occupied target before it registers
// anything, and the volume's data is left where it is.
func TestStandaloneUnits_RestoreRefusesAnOccupiedPoolLocation(t *testing.T) {
	ctx := context.Background()
	src, _, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "acme"}})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	acme := capture.Units[0]

	dst, _, dstReg := barrierTenantNode(t)
	// The surviving volume: registered once, so it holds a store, then
	// forgotten by the node (its records gone), its directory left behind.
	if _, err := dstReg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	roots, err := dstReg.TenantDataRootCandidates(ctx, "acme")
	if err != nil || len(roots) != 1 {
		t.Fatalf("TenantDataRootCandidates = %v, %v", roots, err)
	}
	sentinel := filepath.Join(roots[0], "surviving-data")
	if err := os.WriteFile(sentinel, []byte("tenant data"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := dstReg.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	if err := dstReg.DropTenantRecords(ctx, "acme"); err != nil {
		t.Fatalf("DropTenantRecords: %v", err)
	}

	err = dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data)
	var notEmpty *service.RestoreTargetNotEmptyError
	if !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit onto an occupied pool location = %v, want RestoreTargetNotEmptyError", err)
	}
	if got, err := os.ReadFile(sentinel); err != nil || string(got) != "tenant data" {
		t.Fatalf("the surviving volume's data after the refused restore = %q, %v", got, err)
	}
	if held, err := dstReg.HasTenantState(ctx, "acme"); err != nil || held {
		t.Fatalf("the refused restore left registry state for the tenant: %v, %v", held, err)
	}
}

// TestStandaloneTenantRestore_KeepsLeaseBindings: a tenant restore, whole or
// by database, brings back each restored key's lease binding -- the lease and
// its attachment -- so the restored lease still revokes its keys and still
// expires them.
func TestStandaloneTenantRestore_KeepsLeaseBindings(t *testing.T) {
	for _, tc := range []struct {
		name      string
		databases []string
	}{
		{name: "whole tenant"},
		{name: "database selection", databases: []string{"default"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			reg := newVolumePooledRegistry(t)
			registerVolumeTenant(t, reg, "acme")
			hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
			t.Cleanup(func() { _ = hostReg.CloseAll() })
			src, err := hostReg.Services(ctx, "acme")
			if err != nil {
				t.Fatalf("Services acme: %v", err)
			}
			prefix := string(TenantDatabasePrefix("acme")("default")[0])
			revoked, expiring := prefix+"revoked", prefix+"expiring"
			long, err := src.Lease.Grant(ctx, 600)
			if err != nil {
				t.Fatalf("Grant: %v", err)
			}
			short, err := src.Lease.Grant(ctx, 3)
			if err != nil {
				t.Fatalf("Grant: %v", err)
			}
			if _, err := src.MVCC.PutWithLease(ctx, revoked, []byte("v"), long.ID); err != nil {
				t.Fatalf("PutWithLease: %v", err)
			}
			if _, err := src.MVCC.PutWithLease(ctx, expiring, []byte("v"), short.ID); err != nil {
				t.Fatalf("PutWithLease: %v", err)
			}

			hooks := StandaloneTenantHooks(reg, hostReg)
			hooks.Databases = func(context.Context, string) ([]string, error) { return []string{"default"}, nil }
			hooks.Records = mapRecords{"acme": []byte(`{"id":"acme","barrier_auto_unseal":true}`)}
			provider := service.NewLocalUnitProvider(service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
				func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
					return TenantShardSources(ctx, hostReg, []string{"acme"}, create, hooks)
				}, "")
			unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: tc.databases}
			capture, err := provider.Capture(ctx, []service.BackupUnit{unit})
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}

			reg2 := newVolumePooledRegistry(t)
			hostReg2 := NewTenantHostRegistry(reg2, &lookupDataRootSource{registry: reg2}, volTestLogger())
			t.Cleanup(func() { _ = hostReg2.CloseAll() })
			hooks2 := StandaloneTenantHooks(reg2, hostReg2)
			hooks2.Databases = func(context.Context, string) ([]string, error) { return nil, nil }
			hooks2.Records = mapRecords{}
			target := service.NewLocalUnitProvider(service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
				func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
					return TenantShardSources(ctx, hostReg2, nil, create, hooks2)
				}, "")
			if err := target.RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
				t.Fatalf("RestoreUnit: %v", err)
			}
			dst, err := hostReg2.Services(ctx, "acme")
			if err != nil {
				t.Fatalf("Services acme on the target: %v", err)
			}
			if _, err := getWhenReadable(ctx, t, dst.KV.Get, revoked); err != nil {
				t.Fatalf("restored key: %v", err)
			}

			kv, err := dst.MVCC.GetRevision(ctx, revoked)
			if err != nil {
				t.Fatalf("GetRevision: %v", err)
			}
			if kv.LeaseID == 0 {
				t.Fatal("the restored key reports no lease")
			}
			ttl, err := dst.Lease.TimeToLive(ctx, kv.LeaseID)
			if err != nil {
				t.Fatalf("TimeToLive(%d) of the restored key's lease: %v", kv.LeaseID, err)
			}
			if !holdsKey(ttl.Keys, revoked) {
				t.Fatalf("restored lease %d holds keys %q, want %q attached", kv.LeaseID, ttl.Keys, revoked)
			}
			if err := dst.Lease.Revoke(ctx, kv.LeaseID); err != nil {
				t.Fatalf("Revoke(%d): %v", kv.LeaseID, err)
			}
			if got, err := dst.KV.Get(ctx, revoked); err == nil {
				t.Fatalf("revoking the restored lease left its key: %q", got)
			}

			// The short-lived key and its lease binding were restored: only
			// then does its disappearance prove the restored lease expired.
			if _, err := dst.KV.Get(ctx, expiring); err != nil {
				t.Fatalf("restored short-lived key %q: %v", expiring, err)
			}
			shortKV, err := dst.MVCC.GetRevision(ctx, expiring)
			if err != nil {
				t.Fatalf("GetRevision(%q): %v", expiring, err)
			}
			if shortKV.LeaseID == 0 {
				t.Fatal("the restored short-lived key reports no lease")
			}
			shortTTL, err := dst.Lease.TimeToLive(ctx, shortKV.LeaseID)
			if err != nil {
				t.Fatalf("TimeToLive(%d) of the short-lived key's lease: %v", shortKV.LeaseID, err)
			}
			if !holdsKey(shortTTL.Keys, expiring) {
				t.Fatalf("restored short lease %d holds keys %q, want %q attached", shortKV.LeaseID, shortTTL.Keys, expiring)
			}

			deadline := time.Now().Add(30 * time.Second)
			for {
				_, err := dst.KV.Get(ctx, expiring)
				if err != nil {
					var notFound *service.KeyNotFoundError
					if !errors.As(err, &notFound) {
						t.Fatalf("Get(%q) after its lease's expiry = %v, want *service.KeyNotFoundError", expiring, err)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the restored short lease never expired its key")
				}
				time.Sleep(200 * time.Millisecond)
			}
		})
	}
}

func holdsKey(keys [][]byte, key string) bool {
	for _, k := range keys {
		if string(k) == key {
			return true
		}
	}
	return false
}
