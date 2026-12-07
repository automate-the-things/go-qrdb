package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// inventoryCatalog is systemStoreCatalog with the durable catalog's tenant
// list: each listed id's TenantInfo is read from the system store.
type inventoryCatalog struct {
	systemStoreCatalog
	ids []string
}

func (c inventoryCatalog) ListTenants(ctx context.Context) ([]tenant.TenantInfo, error) {
	var out []tenant.TenantInfo
	for _, id := range c.ids {
		// The real catalog lists the records its store holds: an id
		// without one is not listed.
		rec, err := c.TenantRecord(ctx, id)
		if err != nil || rec == nil {
			continue
		}
		var info tenant.TenantInfo
		if err := json.Unmarshal(rec, &info); err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, nil
}

// A prefix tenant has no barrier, so the barrier registry never lists it:
// the durable catalog does, and a full backup gives it a unit of its own
// that a --tenant selection takes, carrying its records and its databases'
// catalog records, which the system unit then leaves out (#1777 P1).
func TestStandaloneUnits_PrefixTenantIsAUnitFromTheCatalog(t *testing.T) {
	ctx := context.Background()
	src, srcStore, _ := barrierTenantNode(t)
	record, _ := json.Marshal(tenant.TenantInfo{ID: "pfx", Name: "pfx", IsolationType: tenant.IsolationPrefix})
	kv := kvOver(t, srcStore)
	if err := kv.Put(ctx, "__sys:tenants/pfx", record); err != nil {
		t.Fatalf("Put tenant record: %v", err)
	}
	dataKey := tenant.ComposeNamespace("pfx", "sales") + "k"
	if err := kv.Put(ctx, dataKey, []byte("prefix-value")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	catKey := database.CatalogKey("pfx", "sales")
	if err := kv.Put(ctx, catKey, []byte("catalog-record")); err != nil {
		t.Fatalf("Put catalog record: %v", err)
	}
	src.AttachCatalog(inventoryCatalog{systemStoreCatalog: systemStoreCatalog{t: t, stg: srcStore}, ids: []string{"pfx"}})

	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{
		{Kind: service.BackupUnitSystem},
		{Kind: service.BackupUnitTenant, TenantID: "pfx"},
	})
	if err != nil {
		t.Fatalf("Capture of the prefix tenant's unit: %v", err)
	}
	system, pfx := capture.Units[0], capture.Units[1]
	if system.Unit.Kind != service.BackupUnitSystem {
		system, pfx = pfx, system
	}

	t.Run("tenant unit carries the tenant", func(t *testing.T) {
		dst, dstStore, _ := barrierTenantNode(t)
		dst.AttachCatalog(inventoryCatalog{systemStoreCatalog: systemStoreCatalog{t: t, stg: dstStore}, ids: []string{"pfx"}})
		if err := dst.Provider("").RestoreUnit(ctx, pfx.Unit, pfx.Data); err != nil {
			t.Fatalf("RestoreUnit tenant: %v", err)
		}
		dkv := kvOver(t, dstStore)
		for key, want := range map[string]string{dataKey: "prefix-value", catKey: "catalog-record", "__sys:tenants/pfx": string(record)} {
			if got, err := dkv.Get(ctx, key); err != nil || string(got) != want {
				t.Fatalf("%s after the tenant restore = %q, %v; want %q", key, got, err, want)
			}
		}
	})
	t.Run("system unit leaves it out", func(t *testing.T) {
		dst, dstStore, _ := barrierTenantNode(t)
		if err := dst.Provider("").RestoreUnit(ctx, system.Unit, system.Data); err != nil {
			t.Fatalf("RestoreUnit system: %v", err)
		}
		dkv := kvOver(t, dstStore)
		for _, key := range []string{dataKey, catKey} {
			if got, err := dkv.Get(ctx, key); err == nil {
				t.Fatalf("%s restored by the system unit = %q; want it in the tenant's unit only", key, got)
			}
		}
	})
}

// A catalogued isolated tenant whose barrier did not register this boot
// (its pool failed to open) still has data on the node: a full backup
// without its home is not a full backup, so the units refuse.
func TestStandaloneUnits_CataloguedTenantWithoutBarrierFailsTheBackup(t *testing.T) {
	ctx := context.Background()
	src, srcStore, _ := barrierTenantNode(t)
	record, _ := json.Marshal(tenant.TenantInfo{ID: "iso", Name: "iso", IsolationType: tenant.IsolationBarrier, BarrierAutoUnseal: true, VolumePool: "gone"})
	if err := kvOver(t, srcStore).Put(ctx, "__sys:tenants/iso", record); err != nil {
		t.Fatalf("Put tenant record: %v", err)
	}
	src.AttachCatalog(inventoryCatalog{systemStoreCatalog: systemStoreCatalog{t: t, stg: srcStore}, ids: []string{"iso"}})
	p := src.Provider("")
	// A backup that covers the tenant fails closed on it.
	if _, err := p.Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "iso"}}); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("Capture(tenant iso) with an unregistered catalogued tenant = %v; want ErrTenantHostUnavailable", err)
	}
	if _, err := p.Capture(ctx, nil); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("whole-node Capture with an unregistered catalogued tenant = %v; want ErrTenantHostUnavailable", err)
	}
	// A system-only backup leaves the tenant out, and is not blocked by it.
	if _, err := p.Capture(ctx, []service.BackupUnit{{Kind: service.BackupUnitSystem}}); err != nil {
		t.Fatalf("Capture(system) beside an unregistered catalogued tenant = %v; want success", err)
	}
}
