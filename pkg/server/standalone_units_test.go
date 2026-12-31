// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package server

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var systemUnit = service.BackupUnit{Kind: service.BackupUnitSystem}

// catalogOf is a tenant catalog that records ids, or cannot be read.
type catalogOf struct {
	ids []string
	err error
}

func (c catalogOf) RecordedTenantIDs(context.Context) ([]string, error) { return c.ids, c.err }

// listingDatabases is a database service that lists infos, or fails, and
// keeps the tenant it was asked for.
type listingDatabases struct {
	service.DatabaseServicer
	infos  []database.DatabaseInfo
	err    error
	tenant string
}

func (d *listingDatabases) ListForTenant(ctx context.Context) ([]database.DatabaseInfo, error) {
	d.tenant = tenant.FromContext(ctx)
	return d.infos, d.err
}

// localOver is the data plane of an MVCC engine over stg, the way the
// standalone node builds its system data plane over its system store.
func localOver(t *testing.T, stg storage.Storage) *backend.LocalBackend {
	t.Helper()
	eng, err := engine.NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	local := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = local.Close() })
	return local
}

// unitsOver is the units of a node whose system store is stg, fenced by
// local, and whose catalog records the system tenant alone.
func unitsOver(stg storage.Storage, local *backend.LocalBackend) *StandaloneUnits {
	u := NewStandaloneUnits([]string{tenant.DefaultDatabase})
	u.AttachSystem(stg, local)
	u.AttachCatalog(catalogOf{ids: []string{tenantid.System}})
	return u
}

func TestSystemDatabaseLister_ListsTheDefaultAndEachDatabaseOnce(t *testing.T) {
	dbs := &listingDatabases{infos: []database.DatabaseInfo{
		{Name: "orders"}, {Name: tenant.DefaultDatabase}, {Name: "accounts"}, {Name: "orders"},
	}}
	got, err := SystemDatabaseLister(dbs)(context.Background(), "acme")
	if err != nil {
		t.Fatalf("lister: %v", err)
	}
	if want := []string{"accounts", "orders", tenant.DefaultDatabase}; !reflect.DeepEqual(got, want) {
		t.Fatalf("databases = %v; want %v", got, want)
	}
	if dbs.tenant != "acme" {
		t.Fatalf("listed under tenant %q; want acme", dbs.tenant)
	}
	boom := errors.New("catalog down")
	if _, err := SystemDatabaseLister(&listingDatabases{err: boom})(context.Background(), "acme"); !errors.Is(err, boom) {
		t.Fatalf("lister = %v; want %v", err, boom)
	}
}

// TestStandaloneUnits_SystemUnitRoundTrip: the system unit, captured under
// the data plane's own fence, comes back through an engine over the restored
// store, and is refused on a store that holds data, which it leaves alone.
func TestStandaloneUnits_SystemUnitRoundTrip(t *testing.T) {
	ctx := context.Background()
	src := memory.NewStorage()
	srcLocal := localOver(t, src)
	kv := service.NewKVService(srcLocal, 1)
	for _, put := range [][2]string{{"a", "a1"}, {"a", "a2"}, {"b", "b1"}} {
		if err := kv.Put(ctx, put[0], []byte(put[1])); err != nil {
			t.Fatalf("Put %s: %v", put[0], err)
		}
	}
	units := unitsOver(src, srcLocal)
	capture, err := units.Provider("").Capture(ctx, nil)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if len(capture.Units) != 1 || capture.Units[0].Unit.Name() != systemUnit.Name() {
		t.Fatalf("captured %+v; want the system unit alone", capture.Units)
	}
	// The capture released the fence: the node writes again.
	if err := kv.Put(ctx, "after", []byte("x")); err != nil {
		t.Fatalf("Put after the capture: %v", err)
	}
	data := capture.Units[0].Data

	dst := memory.NewStorage()
	if err := unitsOver(dst, localOver(t, dst)).Provider("").RestoreUnit(ctx, systemUnit, data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	restored := service.NewKVService(localOver(t, dst), 1)
	for key, want := range map[string]string{"a": "a2", "b": "b1"} {
		if got, err := restored.Get(ctx, key); err != nil || string(got) != want {
			t.Errorf("restored %s = %q, %v; want %q", key, got, err, want)
		}
	}
	if got, err := restored.Get(ctx, "after"); err == nil {
		t.Errorf("a write after the capture was restored: %q", got)
	}

	var held *service.RestoreTargetNotEmptyError
	if err := units.Provider("").RestoreUnit(ctx, systemUnit, data); !errors.As(err, &held) {
		t.Fatalf("RestoreUnit over data = %v; want *RestoreTargetNotEmptyError", err)
	}
	if got, err := kv.Get(ctx, "after"); err != nil || string(got) != "x" {
		t.Errorf("after the refused restore, after = %q, %v; want x", got, err)
	}
}

// TestStandaloneUnits_OtherTenantRefusesTheBackup: a backup that would leave a
// tenant out is refused with the tenant's name, and so is a restore that
// would need one the node cannot create.
func TestStandaloneUnits_OtherTenantRefusesTheBackup(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	units := unitsOver(stg, localOver(t, stg))
	wantRefused := func(what string, err error) {
		t.Helper()
		var refused *TenantHostError
		if !errors.As(err, &refused) || refused.TenantID != "acme" || !errors.Is(err, ErrTenantHostUnavailable) {
			t.Errorf("%s = %v; want *TenantHostError for acme", what, err)
		}
	}

	_, err := units.Sources(ctx, []service.BackupUnit{systemUnit, {Kind: service.BackupUnitTenant, TenantID: "acme"}})
	wantRefused("Sources creating acme", err)

	units.AttachCatalog(catalogOf{ids: []string{tenantid.System, "acme"}})
	_, err = units.Provider("").Capture(ctx, nil)
	wantRefused("Capture of the node", err)
	_, err = units.Provider("").Capture(ctx, []service.BackupUnit{systemUnit})
	wantRefused("Capture of the system unit", err)
	_, err = units.Provider("").Units(ctx)
	wantRefused("Units", err)
}

// TestStandaloneUnits_UnknownStateRefusesTheBackup: whatever the node cannot
// say about its data refuses the backup rather than leaving data out of it.
func TestStandaloneUnits_UnknownStateRefusesTheBackup(t *testing.T) {
	boom := errors.New("unreadable")
	stg := memory.NewStorage()
	for _, tc := range []struct {
		name  string
		spoil func(*StandaloneUnits)
		want  error
	}{
		{"no system store", func(u *StandaloneUnits) { u.AttachSystem(nil, localOver(t, stg)) }, errNoSystemStore},
		{"no fence", func(u *StandaloneUnits) { u.AttachSystem(stg, nil) }, errNoSystemStore},
		{"no catalog", func(u *StandaloneUnits) { u.AttachCatalog(nil) }, errNoTenantCatalog},
		{"unreadable catalog", func(u *StandaloneUnits) { u.AttachCatalog(catalogOf{err: boom}) }, boom},
		{"a record without an ID", func(u *StandaloneUnits) { u.AttachCatalog(catalogOf{ids: []string{""}}) }, ErrTenantHostUnavailable},
		{"unreadable database list", func(u *StandaloneUnits) {
			u.AttachDatabases(func(context.Context, string) ([]string, error) { return nil, boom })
		}, boom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			units := unitsOver(stg, localOver(t, stg))
			tc.spoil(units)
			if _, err := units.Provider("").Capture(context.Background(), nil); !errors.Is(err, tc.want) {
				t.Fatalf("Capture = %v; want %v", err, tc.want)
			}
		})
	}
}

// TestStandaloneUnits_ListsTheLiveDatabases: the system unit names the
// databases it was built with until the live list is attached, and a
// selection of one is refused, not captured empty.
func TestStandaloneUnits_ListsTheLiveDatabases(t *testing.T) {
	ctx := context.Background()
	stg := memory.NewStorage()
	units := unitsOver(stg, localOver(t, stg))
	wantListed := func(want ...string) {
		t.Helper()
		got, err := units.Provider("").Units(ctx)
		if err != nil || len(got) != 1 || !reflect.DeepEqual(got[0].Databases, want) {
			t.Fatalf("Units = %+v, %v; want the system unit with %v", got, err, want)
		}
	}
	wantListed(tenant.DefaultDatabase)

	dbs := &listingDatabases{infos: []database.DatabaseInfo{{Name: "orders"}}}
	units.AttachDatabases(SystemDatabaseLister(dbs))
	wantListed("orders", tenant.DefaultDatabase)
	if dbs.tenant != tenantid.System {
		t.Errorf("listed under tenant %q; want the system tenant", dbs.tenant)
	}

	selected := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"orders"}}
	if _, err := units.Provider("").Capture(ctx, []service.BackupUnit{selected}); err == nil || !strings.Contains(err.Error(), "no key prefixes") {
		t.Errorf("Capture of one database = %v; want a refusal", err)
	}
}

// TestStandaloneUnits_FenceHoldsTheSystemStore: the fence holds the data
// plane's applier until its release, honours ctx while it waits for another
// cut, and a fence that cannot be taken leaves nothing held.
func TestStandaloneUnits_FenceHoldsTheSystemStore(t *testing.T) {
	stg := memory.NewStorage()
	local := localOver(t, stg)
	units := unitsOver(stg, local)
	ended, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	if _, err := local.Fence(ended); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the data plane's fence under the cut = %v; want it held", err)
	}
	if _, err := units.Fence(ended); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second cut = %v; want it to wait until its deadline", err)
	}
	release()
	release()

	if err := local.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var closed *backend.BackendClosedError
	if _, err := units.Fence(context.Background()); !errors.As(err, &closed) {
		t.Fatalf("Fence of a closed data plane = %v; want *BackendClosedError", err)
	}
	// The refused fence let go: the recycled data plane attaches and fences.
	units.AttachSystem(stg, localOver(t, stg))
	release, err = units.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence of the recycled data plane: %v", err)
	}
	release()
}

// TestStandaloneUnits_RecycleWaitsForTheCut: a data-plane recycle during a
// cut does not put a store in the cut whose writes its fence does not hold.
func TestStandaloneUnits_RecycleWaitsForTheCut(t *testing.T) {
	before, after := memory.NewStorage(), memory.NewStorage()
	synctest.Test(t, func(t *testing.T) {
		units := unitsOver(before, localOver(t, before))
		wantStore := func(want storage.Storage) {
			t.Helper()
			srcs, err := units.Sources(context.Background(), nil)
			if err != nil || len(srcs) != 1 || srcs[0].Store != want {
				t.Fatalf("Sources = %+v, %v; want the store attached at the cut", srcs, err)
			}
		}
		release, err := units.Fence(context.Background())
		if err != nil {
			t.Fatalf("Fence: %v", err)
		}
		recycled := localOver(t, after)
		go units.AttachSystem(after, recycled)
		synctest.Wait()
		wantStore(before)
		release()
		synctest.Wait()
		wantStore(after)
	})
}

// failingFencer refuses every system fence.
type failingFencer struct{ err error }

func (f failingFencer) Fence(context.Context) (func(), error) { return nil, f.err }

// tenantsWriting reports whether hosts admits a tenant write.
func tenantsWriting(hosts *TenantHostRegistry) bool {
	done, ok := hosts.writes.admit()
	if ok {
		done()
	}
	return ok
}

func TestStandaloneUnits_FenceWithoutASystemFencerHoldsOnlyTheTenants(t *testing.T) {
	ctx := context.Background()
	hosts := NewTenantHostRegistry(nil, nil, volTestLogger())
	units := NewStandaloneUnits(nil)
	units.AttachTenants(nil, hosts)
	release, err := units.Fence(ctx)
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	if tenantsWriting(hosts) {
		t.Fatal("a tenant write was admitted under the fence")
	}
	release()
	release()
	if !tenantsWriting(hosts) {
		t.Fatal("tenant writes are still held after release")
	}

	// A system store whose writes nothing can hold is another matter.
	units.AttachSystem(memory.NewStorage(), nil)
	if _, err := units.Fence(ctx); !errors.Is(err, errNoSystemStore) {
		t.Fatalf("Fence of a system store without a fencer = %v; want %v", err, errNoSystemStore)
	}
	if !tenantsWriting(hosts) {
		t.Fatal("the refused fence holds the tenants")
	}
}

// TestStandaloneUnits_FailedSystemFenceReleasesTheTenants: a cut the system
// store refuses leaves neither the tenants nor the cut held.
func TestStandaloneUnits_FailedSystemFenceReleasesTheTenants(t *testing.T) {
	boom := errors.New("system store closed")
	hosts := NewTenantHostRegistry(nil, nil, volTestLogger())
	units := NewStandaloneUnits(nil)
	units.AttachSystem(memory.NewStorage(), failingFencer{err: boom})
	units.AttachTenants(nil, hosts)
	if release, err := units.Fence(context.Background()); !errors.Is(err, boom) || release != nil {
		t.Fatalf("Fence = %v; want %v and no release", err, boom)
	}
	if !tenantsWriting(hosts) {
		t.Fatal("the failed fence holds the tenants")
	}
	if len(units.cut) != 0 {
		t.Fatal("the failed fence holds the cut")
	}
}

func TestStandaloneUnits_FenceHonoursContextWhileTenantsAreHeld(t *testing.T) {
	stg := memory.NewStorage()
	hosts := NewTenantHostRegistry(nil, nil, volTestLogger())
	units := unitsOver(stg, localOver(t, stg))
	units.AttachTenants(nil, hosts)
	holder, err := hosts.fenceWrites(context.Background())
	if err != nil {
		t.Fatalf("fenceWrites: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if release, err := units.Fence(ctx); !errors.Is(err, context.DeadlineExceeded) || release != nil {
		t.Fatalf("Fence while the tenants are held = %v; want context.DeadlineExceeded", err)
	}
	holder()
	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence once the tenants are free: %v", err)
	}
	release()
}

// TestStandaloneUnits_FenceRefusesTenantsItCannotHold: a node that holds an
// isolated tenant but no registry to hold its writes has no cut, and the
// refusal names no tenant.
func TestStandaloneUnits_FenceRefusesTenantsItCannotHold(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	stg := memory.NewStorage()
	units := unitsOver(stg, localOver(t, stg))
	units.AttachTenants(reg, nil)
	release, err := units.Fence(ctx)
	if err != nil {
		t.Fatalf("Fence of a node with no tenant: %v", err)
	}
	release()

	registerVolumeTenant(t, reg, "acme")
	if _, err := units.Fence(ctx); !errors.Is(err, errTenantsUnfenced) || strings.Contains(err.Error(), "acme") {
		t.Fatalf("Fence = %v; want %v, naming no tenant", err, errTenantsUnfenced)
	}
	units.AttachTenants(reg, NewTenantHostRegistry(reg, nil, volTestLogger()))
	if release, err = units.Fence(ctx); err != nil {
		t.Fatalf("Fence once the tenants' registry is attached: %v", err)
	}
	release()
}
