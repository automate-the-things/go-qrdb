package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantShardUnit_ExportImportRoundTrip exports a written tenant host
// shard and imports it into a tenant created for the restore: the import
// stops the target's shard, loads the stream and restarts it, so the
// target serves the exported data.
func TestTenantShardUnit_ExportImportRoundTrip(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	registerVolumeTenant(t, reg, "fresh")
	ctx := context.Background()

	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := src.KV.Put(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatalf("KV.Put %s: %v", k, err)
		}
	}

	snap, err := NewTenantShardUnit(hostReg, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if len(snap) == 0 {
		t.Fatal("ExportSnapshot returned an empty stream")
	}

	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	if err := NewTenantShardUnit(hostReg, "fresh").ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		got, err := getWhenReadable(ctx, t, dst.KV.Get, k)
		if err != nil || string(got) != "v-"+k {
			t.Fatalf("fresh KV.Get %s after import = %q, %v; want v-%s", k, got, err, k)
		}
	}
}

// TestStandaloneTenantHooks_RestoreOntoFreshTenant restores one tenant's
// shard and home records onto a node that lacks it: the production Create
// hook registers and initializes the barrier, so the import and the home
// writes meet an open barrier instead of seal.ErrSealed.
func TestStandaloneTenantHooks_RestoreOntoFreshTenant(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	if err := src.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	snap, err := NewTenantShardUnit(hostReg, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}

	hooks := StandaloneTenantHooks(reg, hostReg)
	create := []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "fresh",
		Record: []byte(`{"id":"fresh","barrier_auto_unseal":true}`)}}
	srcs, err := TenantShardSources(ctx, hostReg, nil, create, hooks)
	if err != nil {
		t.Fatalf("TenantShardSources(create fresh): %v", err)
	}
	if len(srcs) != 1 || !srcs[0].Created {
		t.Fatalf("sources = %+v; want the created fresh tenant", srcs)
	}
	tb, err := reg.GetTenant("fresh")
	if err != nil || tb.IsSealed() {
		t.Fatalf("fresh barrier = %v, sealed %v; want registered and unsealed", err, tb != nil && tb.IsSealed())
	}
	if err := srcs[0].Shard.ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot onto the fresh tenant: %v", err)
	}
	if err := srcs[0].Store.Set([]byte("users/a"), []byte("1")); err != nil {
		t.Fatalf("home Set on the fresh tenant: %v", err)
	}
	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, dst.KV.Get, "k"); err != nil || string(got) != "v" {
		t.Fatalf("fresh KV.Get after import = %q, %v; want v", got, err)
	}
}

// TestStandaloneTenantHooks_CreateTakesBackedUpPosture proves a restore
// provisions a tenant under the barrier posture its backed-up catalog
// record names: a self-managed barrier is never turned into a system
// auto-unseal one (the restore, lacking the admin's credentials, is
// refused and leaves nothing behind), and a unit whose record is missing
// or names another tenant is refused before any provisioning.
func TestStandaloneTenantHooks_CreateTakesBackedUpPosture(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hooks := StandaloneTenantHooks(reg, hostReg)

	noResidue := func(t *testing.T, id string) {
		t.Helper()
		if _, err := reg.GetTenant(id); err == nil {
			t.Fatalf("tenant %s is registered after a refused restore", id)
		}
		if roots, _ := reg.TenantDataRootCandidates(ctx, id); len(roots) != 0 {
			t.Fatalf("tenant %s keeps data roots %v after a refused restore", id, roots)
		}
	}

	self := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "selfm", Record: []byte(`{"id":"selfm"}`)}
	var selfErr *TenantPostureUnknownError
	if _, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{self}, hooks); !errors.As(err, &selfErr) || !selfErr.SelfManaged {
		t.Fatalf("restore of a self-managed tenant = %v; want refused as self-managed", err)
	}
	noResidue(t, "selfm")
	if _, err := reg.RegisterBarrierTenant(ctx, "selfm", false); err != nil {
		t.Fatalf("a tenant created after the refused restore under its id: %v", err)
	}

	for name, rec := range map[string][]byte{"no record": nil, "another tenant's record": []byte(`{"id":"other","barrier_auto_unseal":true}`)} {
		t.Run(name, func(t *testing.T) {
			u := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "norec", Record: rec}
			_, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{u}, hooks)
			var unknown *TenantPostureUnknownError
			if !errors.As(err, &unknown) {
				t.Fatalf("restore without the tenant's record = %v; want TenantPostureUnknownError", err)
			}
			noResidue(t, "norec")
		})
	}

	auto := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "auto", Record: []byte(`{"id":"auto","barrier_auto_unseal":true}`)}
	srcs, err := TenantShardSources(ctx, hostReg, nil, []service.BackupUnit{auto}, hooks)
	if err != nil || len(srcs) != 1 || !srcs[0].Created {
		t.Fatalf("restore of an auto-unseal tenant = %+v, %v; want it created", srcs, err)
	}
	if tb, err := reg.GetTenant("auto"); err != nil || tb.IsSealed() {
		t.Fatalf("auto-unseal barrier = %v; want registered and unsealed", err)
	}
}

// TestTenantShardSources_DatabaseSelection: a tenant unit lists the
// tenant's databases and where each sits, so a capture naming one database
// takes only that database's keys off the tenant host shard, and a restore
// of it onto a fresh tenant writes them there and nothing else.
func TestTenantShardSources_DatabaseSelection(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	acme, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	defaultKey := string(TenantDatabasePrefix("acme")("default")[0]) + "k"
	otherKey := string(TenantDatabasePrefix("acme")("other")[0]) + "k"
	if err := acme.KV.Put(ctx, defaultKey, []byte("default-value")); err != nil {
		t.Fatalf("KV.Put default: %v", err)
	}
	if err := acme.KV.Put(ctx, otherKey, []byte("other-value")); err != nil {
		t.Fatalf("KV.Put other: %v", err)
	}

	hooks := StandaloneTenantHooks(reg, hostReg)
	hooks.Databases = func(context.Context, string) ([]string, error) { return []string{"default", "other"}, nil }
	hooks.Records = mapRecords{"acme": []byte(`{"id":"acme","barrier_auto_unseal":true}`)}
	tenants := []string{"acme"}
	provider := service.NewLocalUnitProvider(service.BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil }),
		func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
			return TenantShardSources(ctx, hostReg, tenants, create, hooks)
		}, "")
	units, err := provider.Units(ctx)
	if err != nil || len(units) != 1 || len(units[0].Databases) != 2 {
		t.Fatalf("Units = %+v, %v; want acme listing default and other", units, err)
	}

	selected := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
	capture, err := provider.Capture(ctx, []service.BackupUnit{selected})
	if err != nil {
		t.Fatalf("Capture(acme/default): %v", err)
	}

	if err := provider.RestoreUnit(ctx, selected, capture.Units[0].Data); err == nil {
		t.Fatal("RestoreUnit onto the existing acme = nil; want refused (not empty)")
	}

	// The restore target is another node, which does not hold acme: the
	// restore creates it and writes the default database's keys alone.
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
	if err := target.RestoreUnit(ctx, selected, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit(acme/default) onto a fresh node: %v", err)
	}
	dst, err := hostReg2.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme on the target: %v", err)
	}
	if got, err := getWhenReadable(ctx, t, dst.KV.Get, defaultKey); err != nil || string(got) != "default-value" {
		t.Fatalf("restored default key = %q, %v; want default-value", got, err)
	}
	if got, err := dst.KV.Get(ctx, otherKey); err == nil {
		t.Fatalf("the other database's key was restored too: %q", got)
	}
}

// TestTenantShardUnit_UnknownTenant refuses a tenant the registry cannot
// resolve, on both directions.
func TestTenantShardUnit_UnknownTenant(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	unit := NewTenantShardUnit(hostReg, "ghost")
	var the *TenantHostError
	if _, err := unit.ExportSnapshot(ctx); !errors.As(err, &the) {
		t.Fatalf("ExportSnapshot unknown tenant = %v; want *TenantHostError", err)
	}
	if err := unit.ImportSnapshot(ctx, []byte("x")); !errors.As(err, &the) {
		t.Fatalf("ImportSnapshot unknown tenant = %v; want *TenantHostError", err)
	}
}

// TestTenantShardSources_CreatedOnlyForNewTenants marks a source Created
// only for a tenant the restore creates; an existing tenant named by the
// restore is returned as is and newTenant is not called for it.
func TestTenantShardSources_CreatedOnlyForNewTenants(t *testing.T) {
	ctx := context.Background()
	var made, discarded []string
	homes := map[string]storage.Storage{"acme": memory.NewStorage(), "beta": memory.NewStorage()}
	hooks := TenantUnitHooks{
		Home:    func(_ context.Context, id string) (storage.Storage, error) { return homes[id], nil },
		Create:  func(_ context.Context, u service.BackupUnit) error { made = append(made, u.TenantID); return nil },
		Discard: func(_ context.Context, id string) error { discarded = append(discarded, id); return nil },
	}
	create := []service.BackupUnit{
		{Kind: service.BackupUnitTenant, TenantID: "acme"},
		{Kind: service.BackupUnitTenant, TenantID: "beta"},
		{Kind: service.BackupUnitSystem},
	}
	srcs, err := TenantShardSources(ctx, nil, []string{"acme"}, create, hooks)
	if err != nil {
		t.Fatalf("TenantShardSources: %v", err)
	}
	if len(made) != 1 || made[0] != "beta" {
		t.Fatalf("Create called for %v; want [beta]", made)
	}
	got := map[string]bool{}
	for _, s := range srcs {
		if s.Shard == nil || s.Store != homes[s.Unit.TenantID] {
			t.Fatalf("source %s lacks its shard part or its home store part", s.Unit.TenantID)
		}
		if (s.Discard != nil) != s.Created {
			t.Fatalf("source %s: Discard set = %v, Created = %v; want Discard only on a created tenant", s.Unit.TenantID, s.Discard != nil, s.Created)
		}
		if s.Discard != nil {
			if err := s.Discard(ctx); err != nil {
				t.Fatalf("Discard: %v", err)
			}
		}
		got[s.Unit.TenantID] = s.Created
	}
	if len(got) != 2 || got["acme"] || !got["beta"] {
		t.Fatalf("Created by tenant = %v; want acme false, beta true", got)
	}
	if len(discarded) != 1 || discarded[0] != "beta" {
		t.Fatalf("Discard removed %v; want [beta]", discarded)
	}

	boom := errors.New("boom")
	_, err = TenantShardSources(ctx, nil, nil, create[:1], TenantUnitHooks{Create: func(context.Context, service.BackupUnit) error { return boom }})
	if !errors.Is(err, boom) {
		t.Fatalf("TenantShardSources create failure = %v; want boom", err)
	}

	discarded = nil
	_, err = TenantShardSources(ctx, nil, nil, create[:1], TenantUnitHooks{
		Home:    func(context.Context, string) (storage.Storage, error) { return nil, boom },
		Create:  hooks.Create,
		Discard: hooks.Discard,
	})
	if !errors.Is(err, boom) || len(discarded) != 1 || discarded[0] != "acme" {
		t.Fatalf("home store failure after create = %v, discarded %v; want boom and the created tenant discarded", err, discarded)
	}
}

// mapRecords is a tenant catalog of raw records keyed by tenant id.
type mapRecords map[string][]byte

func (m mapRecords) TenantRecord(_ context.Context, id string) ([]byte, error) { return m[id], nil }

func (m mapRecords) RestoreTenantRecord(_ context.Context, id string, rec []byte) error {
	if _, ok := m[id]; !ok {
		m[id] = rec
	}
	return nil
}

// TestTenantShardSources_CatalogFromRecords: with the tenant catalog attached
// every tenant unit, existing or created, reads and restores its own
// tenant's record; without it the unit carries no catalog part.
func TestTenantShardSources_CatalogFromRecords(t *testing.T) {
	ctx := context.Background()
	records := mapRecords{"acme": []byte(`{"id":"acme"}`)}
	create := []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "beta"}}
	hooks := TenantUnitHooks{Create: func(context.Context, service.BackupUnit) error { return nil }, Records: records}
	srcs, err := TenantShardSources(ctx, nil, []string{"acme"}, create, hooks)
	if err != nil || len(srcs) != 2 {
		t.Fatalf("TenantShardSources = %d sources, %v; want 2", len(srcs), err)
	}
	for _, src := range srcs {
		if src.Catalog == nil {
			t.Fatalf("unit %s has no catalog", src.Unit.TenantID)
		}
	}
	if rec, err := srcs[0].Catalog.ReadRecord(ctx); err != nil || string(rec) != `{"id":"acme"}` {
		t.Fatalf("acme ReadRecord = %q, %v", rec, err)
	}
	if err := srcs[1].Catalog.RestoreRecord(ctx, []byte(`{"id":"beta"}`)); err != nil || string(records["beta"]) != `{"id":"beta"}` {
		t.Fatalf("beta RestoreRecord: %v; catalog = %q", err, records["beta"])
	}

	hooks.Records = nil
	srcs, err = TenantShardSources(ctx, nil, []string{"acme"}, nil, hooks)
	if err != nil || len(srcs) != 1 || srcs[0].Catalog != nil {
		t.Fatalf("without records: %+v, %v; want one unit, no catalog", srcs, err)
	}
}

// TestTenantShardSources_RefusesLiveTenantIDBeforeCreate: a restore that
// would create a tenant whose id the target already holds -- a catalog
// record of it, or data under its namespace in the shared store, as a
// prefix tenant has without a barrier -- is refused as non-empty before
// Create provisions anything; an unrelated tenant's data does not count.
func TestTenantShardSources_RefusesLiveTenantIDBeforeCreate(t *testing.T) {
	ctx := context.Background()
	unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme"}
	cases := map[string]func() TenantUnitHooks{
		"catalog record": func() TenantUnitHooks {
			return TenantUnitHooks{Records: mapRecords{"acme": []byte(`{"id":"acme"}`)}}
		},
		"shared-store namespace": func() TenantUnitHooks {
			shared := memory.NewStorage()
			key := append(append([]byte{}, TenantStorePrefixes("acme")[0]...), 'k')
			if err := shared.Set(key, []byte("v")); err != nil {
				t.Fatalf("seed: %v", err)
			}
			return TenantUnitHooks{Records: mapRecords{}, SharedStore: shared}
		},
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			created := 0
			hooks := mk()
			hooks.Create = func(context.Context, service.BackupUnit) error { created++; return nil }
			_, err := TenantShardSources(ctx, nil, nil, []service.BackupUnit{unit}, hooks)
			var notEmpty *service.RestoreTargetNotEmptyError
			if !errors.As(err, &notEmpty) || created != 0 {
				t.Fatalf("TenantShardSources = %v, Create called %d times; want RestoreTargetNotEmptyError and no Create", err, created)
			}
		})
	}

	shared := memory.NewStorage()
	other := append(append([]byte{}, TenantStorePrefixes("beta")[0]...), 'k')
	if err := shared.Set(other, []byte("v")); err != nil {
		t.Fatalf("seed: %v", err)
	}
	created := 0
	hooks := TenantUnitHooks{Records: mapRecords{"beta": []byte(`{}`)}, SharedStore: shared,
		Create: func(context.Context, service.BackupUnit) error { created++; return nil }}
	if _, err := TenantShardSources(ctx, nil, nil, []service.BackupUnit{unit}, hooks); err != nil || created != 1 {
		t.Fatalf("TenantShardSources for an unclaimed id = %v, Create called %d times; want success and one Create", err, created)
	}
}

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

// shardLogicalKeys maps a shard part's stored keys to their logical keys.
func shardLogicalKeys(kvs []service.ShardKeyValue) map[string]bool {
	out := make(map[string]bool)
	for _, kv := range kvs {
		if key, ok := mvcc.StoredSelectionKey(kv.Key); ok {
			out[string(key)] = true
		}
	}
	return out
}

func TestTenantShardUnit_UnknownTenantRefusesPinsAndSelections(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	unit := NewTenantShardUnit(hostReg, "ghost")
	var the *TenantHostError
	if _, err := unit.PinExport(ctx, false); !errors.As(err, &the) {
		t.Fatalf("PinExport unknown tenant = %v; want *TenantHostError", err)
	}
	if _, err := unit.ReadPrefixes(ctx, [][]byte{[]byte("a")}); !errors.As(err, &the) {
		t.Fatalf("ReadPrefixes unknown tenant = %v; want *TenantHostError", err)
	}
	if err := unit.WriteKeys(ctx, nil); !errors.As(err, &the) {
		t.Fatalf("WriteKeys unknown tenant = %v; want *TenantHostError", err)
	}
	// An empty prefix selects every database: it is refused before the
	// tenant is resolved.
	if _, err := unit.ReadPrefixes(ctx, [][]byte{[]byte("a"), nil}); !errors.Is(err, errEmptyDatabasePrefix) {
		t.Fatalf("ReadPrefixes with an empty prefix = %v; want errEmptyDatabasePrefix", err)
	}
}

func TestTenantShardUnit_ReadPrefixesSelectsAndWriteKeysRestores(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	registerVolumeTenant(t, reg, "fresh")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	for _, k := range []string{"sel/a", "sel/b", "other/a"} {
		if err := src.KV.Put(ctx, k, []byte("v-"+k)); err != nil {
			t.Fatalf("KV.Put %s: %v", k, err)
		}
	}
	unit := NewTenantShardUnit(hostReg, "acme")
	sel := [][]byte{[]byte("sel/")}

	kvs, err := unit.ReadPrefixes(ctx, sel)
	if err != nil {
		t.Fatalf("ReadPrefixes: %v", err)
	}
	got := shardLogicalKeys(kvs)
	if !got["sel/a"] || !got["sel/b"] || got["other/a"] {
		t.Fatalf("selected logical keys = %v; want sel/a and sel/b only", got)
	}

	// A pin taken without a snapshot reads the same selection, refuses a
	// snapshot export, and refuses an empty prefix.
	pinned, err := unit.PinExport(ctx, false)
	if err != nil {
		t.Fatalf("PinExport: %v", err)
	}
	pin, ok := pinned.(*tenantShardPin)
	if !ok {
		t.Fatalf("PinExport returned %T, want *tenantShardPin", pinned)
	}
	pinnedKVs, err := pin.ReadPrefixes(ctx, sel)
	if err != nil {
		t.Fatalf("pin ReadPrefixes: %v", err)
	}
	if pg := shardLogicalKeys(pinnedKVs); len(pg) != len(got) || !pg["sel/a"] || !pg["sel/b"] {
		t.Fatalf("pinned logical keys = %v; want %v", pg, got)
	}
	if _, err := pin.ReadPrefixes(ctx, [][]byte{nil}); !errors.Is(err, errEmptyDatabasePrefix) {
		t.Fatalf("pin ReadPrefixes with an empty prefix = %v; want errEmptyDatabasePrefix", err)
	}
	if _, err := pin.ExportSnapshot(ctx); !errors.Is(err, errTenantShardNoPinnedSnapshot) {
		t.Fatalf("pin ExportSnapshot without a snapshot = %v; want errTenantShardNoPinnedSnapshot", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatalf("pin Close: %v", err)
	}

	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	if err := NewTenantShardUnit(hostReg, "fresh").WriteKeys(ctx, kvs); err != nil {
		t.Fatalf("WriteKeys: %v", err)
	}
	for _, k := range []string{"sel/a", "sel/b"} {
		v, err := getWhenReadable(ctx, t, dst.KV.Get, k)
		if err != nil || string(v) != "v-"+k {
			t.Fatalf("fresh KV.Get %s after WriteKeys = %q, %v; want v-%s", k, v, err, k)
		}
	}
	if v, err := dst.KV.Get(ctx, "other/a"); err == nil {
		t.Fatalf("an unselected key reached the restore: %q", v)
	}
}

func TestHomeCatalog_ListsDatabasesAndTheDedicatedOnes(t *testing.T) {
	home := memory.NewStorage()
	t.Cleanup(func() { _ = home.Close() })
	put := func(name string, meta database.DatabaseMeta) {
		t.Helper()
		v, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		if err := home.Set(HomeCatalogKey("acme", name), v); err != nil {
			t.Fatal(err)
		}
	}
	put("orders", database.DatabaseMeta{Name: "orders"})
	put("vault", database.DatabaseMeta{DataDir: "/data/vault", Barrier: &database.DatabaseBarrierConfig{Enabled: true}})
	put(tenant.DefaultDatabase, database.DatabaseMeta{Name: tenant.DefaultDatabase})
	if err := home.Set(HomeCatalogKey("other", "elsewhere"), []byte("{}")); err != nil {
		t.Fatal(err)
	}

	dbs, err := homeCatalogDatabases(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDatabases: %v", err)
	}
	if want := []string{"orders", tenant.DefaultDatabase, "vault"}; !reflect.DeepEqual(dbs, want) {
		t.Fatalf("databases = %v; want %v", dbs, want)
	}
	dedicated, err := homeCatalogDedicated(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDedicated: %v", err)
	}
	if want := []string{"vault"}; !reflect.DeepEqual(dedicated, want) {
		t.Fatalf("dedicated = %v; want %v", dedicated, want)
	}

	if err := home.Set(HomeCatalogKey("acme", "broken"), []byte("not json")); err != nil {
		t.Fatal(err)
	}
	if _, err := homeCatalogDedicated(home, "acme"); err == nil {
		t.Fatal("homeCatalogDedicated read a corrupt catalog record")
	}
}

func TestTenantPostureUnknownError_NamesTheTenantAndTheCause(t *testing.T) {
	for _, tc := range []struct {
		err  *TenantPostureUnknownError
		want string
	}{
		{&TenantPostureUnknownError{TenantID: "acme"}, "no catalog record names its barrier posture"},
		{&TenantPostureUnknownError{TenantID: "acme", SelfManaged: true}, "self-managed"},
	} {
		msg := tc.err.Error()
		if !strings.Contains(msg, "tenant acme") || !strings.Contains(msg, tc.want) {
			t.Fatalf("Error() = %q; want the tenant and %q", msg, tc.want)
		}
	}
}
