package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// scopedBackup runs a backup the way the backup service does: the node's
// units are listed, the request's selection picked from them by name, and
// only the picked units captured (nil: the whole node).
func scopedBackup(ctx context.Context, p service.StandaloneUnitProvider, picked []service.BackupUnit) error {
	all, err := p.Units(ctx)
	if err != nil {
		return err
	}
	if picked == nil {
		_, err = p.Capture(ctx, nil)
		return err
	}
	have := make(map[string]bool, len(all))
	for _, u := range all {
		have[u.Name()] = true
	}
	for _, u := range picked {
		if !have[u.Name()] {
			return &service.BackupUnitNotFoundError{Unit: u.Name()}
		}
	}
	_, err = p.Capture(ctx, picked)
	return err
}

// TestStandaloneUnits_SealedSiblingBlocksOnlyItsOwnUnit: a sealed isolated
// tenant blocks no backup that leaves it out. A system-database backup on
// the node succeeds; a backup that selects the sealed tenant, and a
// whole-node backup, fail closed on it.
func TestStandaloneUnits_SealedSiblingBlocksOnlyItsOwnUnit(t *testing.T) {
	ctx := context.Background()
	units, _, reg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, units, reg, "sealed")
	if err := reg.SealTenant("sealed"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	// A sealed tenant's dedicated-store and vector listings read its
	// sealed stores, and fail.
	errSealedStore := errors.New("tenant barrier sealed")
	sealedLister := func(_ context.Context, id string) ([]string, error) {
		if id == "sealed" {
			return nil, errSealedStore
		}
		return nil, nil
	}
	units.AttachDedicated(sealedLister)
	units.AttachVectors(sealedLister)
	p := units.Provider("")

	if err := scopedBackup(ctx, p, []service.BackupUnit{{Kind: service.BackupUnitSystem}}); err != nil {
		t.Fatalf("system backup beside a sealed tenant = %v; want success", err)
	}
	if err := scopedBackup(ctx, p, []service.BackupUnit{{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}}); err != nil {
		t.Fatalf("system-database backup beside a sealed tenant = %v; want success", err)
	}
	if err := scopedBackup(ctx, p, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "sealed"}}); err == nil {
		t.Fatal("backup selecting the sealed tenant succeeded; want it refused")
	}
	if err := scopedBackup(ctx, p, nil); err == nil {
		t.Fatal("whole-node backup with a sealed tenant succeeded; want it refused")
	}
}

// TestStandaloneUnits_UnavailableCataloguedTenantBlocksOnlyItsOwnUnit: a
// catalogued isolated tenant whose barrier did not come up on this boot
// fails a backup that selects it, and the whole-node backup, but not a
// system-database backup.
func TestStandaloneUnits_UnavailableCataloguedTenantBlocksOnlyItsOwnUnit(t *testing.T) {
	ctx := context.Background()
	units, stg, _ := barrierTenantNode(t)
	record, _ := json.Marshal(tenant.TenantInfo{ID: "iso", Name: "iso", IsolationType: tenant.IsolationBarrier, BarrierAutoUnseal: true, VolumePool: "gone"})
	if err := kvOver(t, stg).Put(ctx, "__sys:tenants/iso", record); err != nil {
		t.Fatalf("Put tenant record: %v", err)
	}
	units.AttachCatalog(inventoryCatalog{systemStoreCatalog: systemStoreCatalog{t: t, stg: stg}, ids: []string{"iso"}})
	p := units.Provider("")

	if err := scopedBackup(ctx, p, []service.BackupUnit{{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}}); err != nil {
		t.Fatalf("system-database backup beside an unavailable tenant = %v; want success", err)
	}
	if err := scopedBackup(ctx, p, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "iso"}}); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("backup selecting the unavailable tenant = %v; want ErrTenantHostUnavailable", err)
	}
	if err := scopedBackup(ctx, p, nil); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("whole-node backup with an unavailable tenant = %v; want ErrTenantHostUnavailable", err)
	}
	// A restore target check of the system unit alone is not blocked by
	// it either.
	if err := p.CheckRestoreTargets(ctx, []service.BackupUnit{{Kind: service.BackupUnitSystem, Databases: []string{"absent"}}}, false); err != nil {
		t.Fatalf("CheckRestoreTargets(system) beside an unavailable tenant = %v; want nil", err)
	}
}

// unopenableCatalog is a database catalog recording one database on a
// dedicated local store whose data directory cannot be created.
type unopenableCatalog struct {
	database.Catalog
	meta database.DatabaseMeta
}

func (c unopenableCatalog) ListTenant(_ context.Context, tenantID string) ([]database.DatabaseMeta, error) {
	if tenantID != c.meta.TenantID {
		return nil, nil
	}
	return []database.DatabaseMeta{c.meta}, nil
}

func (c unopenableCatalog) List(context.Context) ([]database.DatabaseMeta, error) {
	return []database.DatabaseMeta{c.meta}, nil
}

func (c unopenableCatalog) Get(_ context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	if tenantID == c.meta.TenantID && name == c.meta.Name {
		return c.meta, nil
	}
	return database.DatabaseMeta{}, &database.NotFoundError{Name: name}
}

// TestCatalogDedicatedDatabaseLister_RefusesADatabaseThatDoesNotOpen: a
// database on a dedicated local store that fails to open is listed from the
// durable catalog all the same, so a backup covering its tenant is refused
// by name rather than taken without it.
func TestCatalogDedicatedDatabaseLister_RefusesADatabaseThatDoesNotOpen(t *testing.T) {
	ctx := context.Background()
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	m := database.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	m.SetCatalog(unopenableCatalog{meta: database.DatabaseMeta{
		TenantID: tenantid.System,
		Name:     "vault",
		Backend:  database.BackendPebble,
		DataDir:  filepath.Join(blocker, "vault"),
		Barrier:  &database.DatabaseBarrierConfig{Enabled: true},
	}})

	// The database service's listing leaves it out: it does not open.
	infos, err := m.ListForTenant(tenant.WithTenantID(ctx, tenantid.System))
	if err != nil {
		t.Fatalf("ListForTenant: %v", err)
	}
	for _, info := range infos {
		if info.Name == "vault" {
			t.Fatal("ListForTenant listed a database that cannot open; the test's premise is gone")
		}
	}

	listed, err := CatalogDedicatedDatabaseLister(m)(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("CatalogDedicatedDatabaseLister: %v", err)
	}
	if len(listed) != 1 || listed[0] != "vault" {
		t.Fatalf("CatalogDedicatedDatabaseLister = %v; want [vault]", listed)
	}

	units, _, _ := barrierTenantNode(t)
	units.AttachDedicated(CatalogDedicatedDatabaseLister(m))
	_, err = units.Provider("").Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitSystem}})
	var dedicated *service.BackupDedicatedStoreError
	if !errors.As(err, &dedicated) {
		t.Fatalf("Capture with an unopenable dedicated database = %v; want *BackupDedicatedStoreError", err)
	}
}
