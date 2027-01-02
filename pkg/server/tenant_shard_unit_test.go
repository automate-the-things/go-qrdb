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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// shardUnitRegistry returns a registry with a running Host for each tenant.
func shardUnitRegistry(t *testing.T, tenants ...string) (*seal.BarrierRegistry, *TenantHostRegistry, map[string]*DatabaseServices) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hosts.CloseAll() })
	svcs := make(map[string]*DatabaseServices, len(tenants))
	for _, id := range tenants {
		registerVolumeTenant(t, reg, id)
		s, err := hosts.Services(context.Background(), id)
		if err != nil {
			t.Fatalf("Services %s: %v", id, err)
		}
		svcs[id] = s
	}
	return reg, hosts, svcs
}

func putAll(t *testing.T, s *DatabaseServices, value string, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if err := s.KV.Put(context.Background(), k, []byte(value+k)); err != nil {
			t.Fatalf("KV.Put %s: %v", k, err)
		}
	}
}

func wantAll(t *testing.T, s *DatabaseServices, value string, keys ...string) {
	t.Helper()
	ctx := context.Background()
	for _, k := range keys {
		got, err := getWhenReadable(ctx, t, s.KV.Get, k)
		if err != nil || string(got) != value+k {
			t.Fatalf("KV.Get %s = %q, %v; want %s", k, got, err, value+k)
		}
	}
}

// TestTenantShardUnit_ExportImportRoundTrip exports a written tenant host
// shard and imports it into another tenant: the import stops the target's
// shard, loads the stream and restarts it, so the target serves the exported
// data in place of its own and takes writes again, and the source keeps its
// state.
func TestTenantShardUnit_ExportImportRoundTrip(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme", "fresh")
	ctx := context.Background()
	putAll(t, svcs["acme"], "v-", "a", "b", "c", "d")
	putAll(t, svcs["fresh"], "own-", "z")

	snap, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	if len(snap) == 0 {
		t.Fatal("ExportSnapshot returned an empty stream")
	}
	if err := NewTenantShardUnit(hosts, "fresh").ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}

	wantAll(t, svcs["fresh"], "v-", "a", "b", "c", "d")
	if got, err := getWhenReadable(ctx, t, svcs["fresh"].KV.Get, "z"); err == nil && got != nil {
		t.Fatalf("the target kept its own record z = %q after the import", got)
	}
	putAll(t, svcs["fresh"], "after-", "e")
	wantAll(t, svcs["fresh"], "after-", "e")
	wantAll(t, svcs["acme"], "v-", "a", "b", "c", "d")
	if got, err := getWhenReadable(ctx, t, svcs["acme"].KV.Get, "e"); err == nil && got != nil {
		t.Fatalf("a write to the target reached the source: e = %q", got)
	}
}

func TestTenantShardUnit_UnknownTenant(t *testing.T) {
	_, hosts, _ := shardUnitRegistry(t)
	ctx := context.Background()

	unit := NewTenantShardUnit(hosts, "ghost")
	var the *TenantHostError
	if _, err := unit.ExportSnapshot(ctx); !errors.As(err, &the) || the.TenantID != "ghost" || the.Op != "data-root" {
		t.Fatalf("ExportSnapshot unknown tenant = %v; want a data-root *TenantHostError for it", err)
	}
	the = nil
	if err := unit.ImportSnapshot(ctx, []byte("x")); !errors.As(err, &the) || the.TenantID != "ghost" || the.Op != "data-root" {
		t.Fatalf("ImportSnapshot unknown tenant = %v; want a data-root *TenantHostError for it", err)
	}
	if hosts.Started("ghost") {
		t.Fatal("a refused unit started a host for the unknown tenant")
	}

	unit = NewTenantShardUnit(nil, "acme")
	if _, err := unit.ExportSnapshot(ctx); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("ExportSnapshot without a registry = %v; want %v", err, ErrTenantHostUnavailable)
	}
	if err := unit.ImportSnapshot(ctx, []byte("x")); !errors.Is(err, ErrTenantHostUnavailable) {
		t.Fatalf("ImportSnapshot without a registry = %v; want %v", err, ErrTenantHostUnavailable)
	}
}

// TestTenantShardUnit_FailedImportKeepsTheShard imports streams that do not
// load: each is refused with an error that names the tenant and the cause,
// and the shard serves what it had and takes writes.
func TestTenantShardUnit_FailedImportKeepsTheShard(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme", "donor")
	ctx := context.Background()
	unit := NewTenantShardUnit(hosts, "acme")
	// The donor's stream is newer than the shard, so only its missing end
	// refuses it.
	for range 40 {
		putAll(t, svcs["donor"], "donor-", "a")
	}
	newer, err := NewTenantShardUnit(hosts, "donor").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot donor: %v", err)
	}
	putAll(t, svcs["acme"], "v-", "a")
	older, err := unit.ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	putAll(t, svcs["acme"], "v-", "b", "c")

	var (
		stale  *service.StaleSnapshotImportError
		failed *service.ShardSnapshotError
	)
	for _, tc := range []struct {
		name string
		data []byte
		is   func(error) bool
	}{
		{"empty", nil, func(err error) bool { return errors.Is(err, errTenantShardSnapshotEmpty) }},
		{"malformed", []byte("not a snapshot"), func(err error) bool { return errors.As(err, &failed) && failed.Op == "import" }},
		{"truncated", newer[:len(newer)/2], func(err error) bool { return errors.As(err, &failed) && failed.Op == "import" }},
		{"older than the shard", older, func(err error) bool { return errors.As(err, &stale) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := unit.ImportSnapshot(ctx, tc.data)
			var the *TenantHostError
			if !errors.As(err, &the) || the.TenantID != "acme" || the.Op != "restore" || !tc.is(err) {
				t.Fatalf("ImportSnapshot = %v (%T); want a restore *TenantHostError of the cause", err, err)
			}
			wantAll(t, svcs["acme"], "v-", "a", "b", "c")
			putAll(t, svcs["acme"], "w-", "after")
			wantAll(t, svcs["acme"], "w-", "after")
		})
	}
}

// TestTenantShardUnit_ImportRefusedAfterTheSealPause imports between a
// whole-node seal's pause and its wipe: the import is refused before the
// shard is stopped, since its restart would leave a shard serving that the
// pause never saw.
func TestTenantShardUnit_ImportRefusedAfterTheSealPause(t *testing.T) {
	reg, hosts, svcs := shardUnitRegistry(t, "acme", "fresh")
	ctx := context.Background()
	putAll(t, svcs["acme"], "v-", "a", "b", "c")
	snap, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	p := newShardPauser(&fakeShardHost{}, reg, nil)
	p.SetTenants(nil, hosts)
	p.setSealed(true)

	unit := NewTenantShardUnit(hosts, "fresh")
	if err := unit.ImportSnapshot(ctx, snap); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("ImportSnapshot after the pause = %v; want %v", err, seal.ErrSealed)
	}
	p.setSealed(false)
	putAll(t, svcs["fresh"], "own-", "z")
	wantAll(t, svcs["fresh"], "own-", "z")
}

// TestTenantShardUnit_ImportRefusedWithoutTheTenantKey imports into a tenant
// whose Host runs but whose barrier is sealed, or gone: the shard could not be
// started again, so it is not stopped.
func TestTenantShardUnit_ImportRefusedWithoutTheTenantKey(t *testing.T) {
	reg, hosts, _ := shardUnitRegistry(t, "acme")
	th, err := hosts.host(context.Background(), "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	tb, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := hosts.shardRestarter(th); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("shardRestarter under a sealed barrier = %v; want %v", err, seal.ErrSealed)
	}
	if _, err := hosts.shardRestarter(&tenantHost{tenantID: "ghost"}); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("shardRestarter without a barrier = %v; want %v", err, seal.ErrTenantNotFound)
	}
}

// TestTenantShardUnit_RestartKeepsTheRaftSettings: the shard an import starts
// again runs with the node's raft settings, as the Host started it.
func TestTenantShardUnit_RestartKeepsTheRaftSettings(t *testing.T) {
	_, hosts, _ := shardUnitRegistry(t, "acme")
	withTenantHostRaftConfig(qrdbconfig.RaftConfig{SnapshotEntries: 40, CompactionOverhead: 10})(hosts)
	th, err := hosts.host(context.Background(), "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	r, err := hosts.shardRestarter(th)
	if err != nil {
		t.Fatalf("shardRestarter: %v", err)
	}
	if _, want := buildTenantRaftConfigs(th.dataRoot, hosts.raftCfg); !reflect.DeepEqual(r.shardCfg, want) {
		t.Fatalf("restart configuration = %+v; want the Host's, %+v", r.shardCfg, want)
	}
	if r.shardCfg.SnapshotEntries != 40 || r.shardCfg.CompactionOverhead != 10 {
		t.Fatalf("restart snapshot, overhead = %d, %d; want the raft section's 40, 10", r.shardCfg.SnapshotEntries, r.shardCfg.CompactionOverhead)
	}
}

// TestTenantShardUnit_ClosedHost runs the unit's steps against a Host that was
// closed after it was resolved: each reports the tenant and the step.
func TestTenantShardUnit_ClosedHost(t *testing.T) {
	_, hosts, _ := shardUnitRegistry(t, "acme")
	th, err := hosts.host(context.Background(), "acme")
	if err != nil {
		t.Fatalf("host: %v", err)
	}
	r, err := hosts.shardRestarter(th)
	if err != nil {
		t.Fatalf("shardRestarter: %v", err)
	}
	if err := th.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var the *TenantHostError
	if err := r.StopForRestore(tenantHostShardID); !errors.As(err, &the) || the.Op != "stop-shard" {
		t.Fatalf("StopForRestore = %v; want a stop-shard *TenantHostError", err)
	}
	if err := r.RestartAfterRestore(context.Background(), tenantHostShardID); !errors.As(err, &the) || the.Op != "start-shard" {
		t.Fatalf("RestartAfterRestore = %v; want a start-shard *TenantHostError", err)
	}
	if _, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(context.Background()); !errors.As(err, &the) || the.Op != "snapshot" {
		t.Fatalf("ExportSnapshot = %v; want a snapshot *TenantHostError", err)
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
	if want := []string{tenant.DefaultDatabase, "orders", "vault"}; !sameNames(dbs, want) {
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
	if _, err := homeCatalogDedicated(home, "acme"); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("homeCatalogDedicated over a corrupt record = %v; want an error naming it", err)
	}
}

// sameNames reports whether got holds exactly the names of want, sorted.
func sameNames(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	have := make(map[string]bool, len(got))
	for i, n := range got {
		if i > 0 && got[i-1] >= n {
			return false
		}
		have[n] = true
	}
	for _, n := range want {
		if !have[n] {
			return false
		}
	}
	return true
}

// TestHomeCatalogKey_IsTheKeyTheCatalogWrites creates a database through the
// catalog and lists it from the records it left: a key of another layout
// would list none, and a backup would miss the database without an error.
func TestHomeCatalogKey_IsTheKeyTheCatalogWrites(t *testing.T) {
	ctx := context.Background()
	kv := kvstoretest.NewGuardedMemoryStore()
	cat, err := database.NewKVCatalog(kv, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	if err := cat.Create(ctx, database.DatabaseMeta{TenantID: "acme", Name: "orders"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	home := memory.NewStorage()
	t.Cleanup(func() { _ = home.Close() })
	if err := kv.Scan(ctx, "", func(key string, value []byte) error { return home.Set([]byte(key), value) }); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	dbs, err := homeCatalogDatabases(home, "acme")
	if err != nil {
		t.Fatalf("homeCatalogDatabases: %v", err)
	}
	if want := []string{tenant.DefaultDatabase, "orders"}; !sameNames(dbs, want) {
		t.Fatalf("databases = %v; want %v", dbs, want)
	}
}

// faultyCatalog is a home store whose iterator ends with an error, or fails
// to close.
type faultyCatalog struct {
	storage.Reader
	readErr, closeErr error
	closed            int
}

func (f *faultyCatalog) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &faultyIterator{Iterator: f.Reader.NewIterator(opts), home: f}
}

type faultyIterator struct {
	storage.Iterator
	home *faultyCatalog
}

func (i *faultyIterator) Error() error { return i.home.readErr }

func (i *faultyIterator) Close() error {
	i.home.closed++
	return errors.Join(i.Iterator.Close(), i.home.closeErr)
}

// TestHomeCatalog_UnreadableStoreIsNotAShortList fails the listing when the
// store cannot be read to its end or a record names no database, and closes
// the iterator each time.
func TestHomeCatalog_UnreadableStoreIsNotAShortList(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name string
		home *faultyCatalog
		key  string
		want error
	}{
		{"read", &faultyCatalog{readErr: boom}, "orders", boom},
		{"close", &faultyCatalog{closeErr: boom}, "orders", boom},
		{"unnamed record", &faultyCatalog{}, "", errHomeCatalogRecordUnnamed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewStorage()
			t.Cleanup(func() { _ = mem.Close() })
			if err := mem.Set(HomeCatalogKey("acme", tc.key), []byte("{}")); err != nil {
				t.Fatal(err)
			}
			tc.home.Reader = mem
			var the *TenantHostError
			if got, err := homeCatalogDatabases(tc.home, "acme"); got != nil || !errors.Is(err, tc.want) || !errors.As(err, &the) || the.TenantID != "acme" {
				t.Fatalf("homeCatalogDatabases = %v, %v; want %v naming the tenant", got, err, tc.want)
			}
			if got, err := homeCatalogDedicated(tc.home, "acme"); got != nil || !errors.Is(err, tc.want) {
				t.Fatalf("homeCatalogDedicated = %v, %v; want %v", got, err, tc.want)
			}
			if tc.home.closed != 2 {
				t.Fatalf("closed %d iterators; want 2", tc.home.closed)
			}
		})
	}
}

// TestOpenEach_OpensInOrderAndStopsAtTheFirstFailure skips the default
// database, which has no record to open, and names the one that failed.
func TestOpenEach_OpensInOrderAndStopsAtTheFirstFailure(t *testing.T) {
	boom := errors.New("boom")
	var opened []string
	open := openEach("acme", func(_ context.Context, tenantID, name string) error {
		opened = append(opened, tenantID+"/"+name)
		if name == "bad" {
			return boom
		}
		return nil
	})
	if err := open(context.Background(), []string{tenant.DefaultDatabase, "orders"}); err != nil {
		t.Fatalf("open: %v", err)
	}
	err := open(context.Background(), []string{"bad", "never"})
	var the *TenantHostError
	if !errors.Is(err, boom) || !errors.As(err, &the) || the.TenantID != "acme" || !strings.Contains(err.Error(), `"bad"`) {
		t.Fatalf("open = %v; want %v naming the tenant and the database", err, boom)
	}
	if want := []string{"acme/orders", "acme/bad"}; !reflect.DeepEqual(opened, want) {
		t.Fatalf("opened = %v; want %v", opened, want)
	}
}

// A tenant the node does not hold is created again under a key of its own,
// and the data restored into it is stored encrypted under that key.
func TestStandaloneTenantHooks_RestoreOntoFreshTenant(t *testing.T) {
	ctx := context.Background()
	reg, hosts, svcs := shardUnitRegistry(t, "acme")
	putAll(t, svcs["acme"], "v-", "k")
	snap, err := NewTenantShardUnit(hosts, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}

	hooks := StandaloneTenantHooks(reg, hosts)
	hooks.Records = mapRecords{}
	create := []service.BackupUnit{{Kind: service.BackupUnitTenant, TenantID: "fresh",
		Record: []byte(`{"id":"fresh","isolation_type":"volume","barrier_auto_unseal":true}`)}}
	srcs, err := TenantShardSources(ctx, hosts, nil, create, hooks)
	if err != nil {
		t.Fatalf("TenantShardSources(create fresh): %v", err)
	}
	if len(srcs) != 1 || !srcs[0].Created {
		t.Fatalf("sources = %+v; want the created fresh tenant", srcs)
	}
	tb, err := reg.GetTenant("fresh")
	if err != nil || tb.IsSealed() {
		t.Fatalf("fresh barrier = %v; want registered and unsealed", err)
	}
	if err := srcs[0].Shard.ImportSnapshot(ctx, snap); err != nil {
		t.Fatalf("ImportSnapshot onto the fresh tenant: %v", err)
	}
	dst, err := hosts.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	wantAll(t, dst, "v-", "k")

	const secret = "home-plaintext"
	if err := srcs[0].Store.Set([]byte("users/a"), []byte(secret)); err != nil {
		t.Fatalf("home Set on the fresh tenant: %v", err)
	}
	if got, err := tb.Get(ctx, "users/a"); err != nil || string(got) != secret {
		t.Fatalf("users/a through the fresh barrier = %q, %v; want %q", got, err, secret)
	}
	source, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	if err := tb.ScanStored(ctx, "users/", func(key string, stored []byte) error {
		found = true
		if bytes.Contains(stored, []byte(secret)) {
			t.Errorf("%s is stored in plaintext", key)
		}
		if got, err := source.Decrypt(stored); err == nil {
			t.Errorf("the source tenant's barrier decrypts %s to %q", key, got)
		}
		return nil
	}); err != nil || !found {
		t.Fatalf("ScanStored = %v, found %v; want the stored home record", err, found)
	}
}

// A tenant is created only with the barrier posture its backed-up record
// names. A record that names none, or one a restore cannot reproduce, is
// refused and leaves no tenant behind.
func TestStandaloneTenantHooks_CreateTakesBackedUpPosture(t *testing.T) {
	ctx := context.Background()
	reg, hosts, _ := shardUnitRegistry(t)
	alloc := restoreAllocator(t, reg)
	hooks := StandaloneTenantHooks(reg, hosts)
	hooks.Records = mapRecords{}
	restore := func(u service.BackupUnit) ([]service.StandaloneUnitSource, error) {
		return TenantShardSources(ctx, hosts, nil, []service.BackupUnit{u}, hooks)
	}

	for name, tc := range map[string]struct {
		record      string
		selfManaged bool
	}{
		"self-managed":            {`{"id":"acme","isolation_type":"volume"}`, true},
		"no record":               {``, false},
		"undecodable record":      {`{"id":`, false},
		"another tenant's record": {`{"id":"other","isolation_type":"volume","barrier_auto_unseal":true}`, false},
		"prefix isolation":        {`{"id":"acme","isolation_type":"prefix","barrier_auto_unseal":true}`, false},
		"no isolation type":       {`{"id":"acme","barrier_auto_unseal":true}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := restore(service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Record: []byte(tc.record)})
			var unknown *TenantPostureUnknownError
			if !errors.As(err, &unknown) || unknown.TenantID != "acme" || unknown.SelfManaged != tc.selfManaged {
				t.Fatalf("restore = %v; want TenantPostureUnknownError, self-managed %v", err, tc.selfManaged)
			}
			wantNoTenant(t, reg, alloc, "acme")
		})
	}

	t.Run("a keyring", func(t *testing.T) {
		u := acmeUnit(true)
		u.Keyring = []byte("keyring")
		if _, err := restore(u); !errors.Is(err, errTenantKeyringNotImported) {
			t.Fatalf("restore of a unit with a keyring = %v; want it refused", err)
		}
		wantNoTenant(t, reg, alloc, "acme")
	})

	for _, isolation := range []string{"barrier", "volume", "raft"} {
		t.Run(isolation, func(t *testing.T) {
			id := "auto-" + isolation
			srcs, err := restore(service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id,
				Record: []byte(`{"id":"` + id + `","isolation_type":"` + isolation + `","barrier_auto_unseal":true}`)})
			if err != nil || len(srcs) != 1 || !srcs[0].Created {
				t.Fatalf("restore = %+v, %v; want the tenant created", srcs, err)
			}
			if tb, err := reg.GetTenant(id); err != nil || tb.IsSealed() {
				t.Fatalf("barrier = %v; want registered and unsealed", err)
			}
		})
	}
}

// mapRecords is a tenant catalog in memory.
type mapRecords map[string][]byte

func (m mapRecords) TenantRecord(_ context.Context, id string) ([]byte, error) {
	return m[id], nil
}

func (m mapRecords) RestoreTenantRecord(_ context.Context, id string, record []byte) error {
	if _, ok := m[id]; !ok {
		m[id] = bytes.Clone(record)
	}
	return nil
}

func (m mapRecords) RemoveTenantRecord(_ context.Context, id string, record []byte) error {
	held, ok := m[id]
	if ok && !bytes.Equal(held, record) {
		return tenant.ErrConcurrentUpdate
	}
	delete(m, id)
	return nil
}

// faultyRecords is a tenant catalog whose calls a test replaces.
type faultyRecords struct {
	mapRecords
	read    func(id string) ([]byte, error)
	restore func(id string, record []byte) error
}

func (f *faultyRecords) TenantRecord(ctx context.Context, id string) ([]byte, error) {
	if f.read != nil {
		return f.read(id)
	}
	return f.mapRecords.TenantRecord(ctx, id)
}

func (f *faultyRecords) RestoreTenantRecord(ctx context.Context, id string, record []byte) error {
	if f.restore != nil {
		return f.restore(id, record)
	}
	return f.mapRecords.RestoreTenantRecord(ctx, id, record)
}

// tenantUnits returns a tenant unit for each ID.
func tenantUnits(ids ...string) []service.BackupUnit {
	units := make([]service.BackupUnit, 0, len(ids))
	for _, id := range ids {
		units = append(units, service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id, Record: []byte("rec-" + id)})
	}
	return units
}

// tenantLog records the tenants the hooks created and discarded.
type tenantLog struct{ created, discarded []string }

// hooks returns hooks that log to l and keep their records in records.
func (l *tenantLog) hooks(records TenantCatalogRecords) TenantUnitHooks {
	return TenantUnitHooks{
		Create: func(_ context.Context, u service.BackupUnit) error {
			l.created = append(l.created, u.TenantID)
			return nil
		},
		Discard: func(ctx context.Context, id string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			l.discarded = append(l.discarded, id)
			return nil
		},
		Records: records,
	}
}

func (l *tenantLog) want(t *testing.T, created, discarded []string) {
	t.Helper()
	if !slices.Equal(l.created, created) || !slices.Equal(l.discarded, discarded) {
		t.Errorf("created %v, discarded %v; want %v, %v", l.created, l.discarded, created, discarded)
	}
}

// TestTenantShardSources_CreatedOnlyForNewTenants lists a tenant the node
// holds and restores a new one: only the new one is created, marked Created
// and discardable, and the units carry each tenant's own parts.
func TestTenantShardSources_CreatedOnlyForNewTenants(t *testing.T) {
	_, hosts, svcs := shardUnitRegistry(t, "acme", "beta")
	ctx := context.Background()
	putAll(t, svcs["acme"], "v-", "a")
	homes := map[string]storage.Storage{"acme": memory.NewStorage(), "beta": memory.NewStorage()}

	var log tenantLog
	hooks := log.hooks(mapRecords{"acme": []byte("rec-acme")})
	hooks.Home = func(_ context.Context, id string) (storage.Storage, error) { return homes[id], nil }
	hooks.Databases = func(_ context.Context, id string) ([]string, error) { return []string{id + "-db"}, nil }

	create := append([]service.BackupUnit{{Kind: service.BackupUnitSystem}}, tenantUnits("acme", "beta", "beta")...)
	srcs, err := TenantShardSources(ctx, hosts, []string{"acme", "acme"}, create, hooks)
	if err != nil {
		t.Fatalf("TenantShardSources: %v", err)
	}
	log.want(t, []string{"beta"}, nil)
	if len(srcs) != 2 {
		t.Fatalf("got %d sources, want acme and beta once each", len(srcs))
	}
	for i, id := range []string{"acme", "beta"} {
		src := srcs[i]
		if src.Unit.Kind != service.BackupUnitTenant || src.Unit.TenantID != id {
			t.Fatalf("source %d is unit %s, want tenant %s", i, src.Unit.Name(), id)
		}
		if src.Store != homes[id] {
			t.Errorf("%s: the source does not carry the tenant's own home store", id)
		}
		if !slices.Equal(src.Unit.Databases, []string{id + "-db"}) {
			t.Errorf("%s: databases = %v", id, src.Unit.Databases)
		}
		if isNew := id == "beta"; src.Created != isNew || (src.Discard != nil) != isNew {
			t.Errorf("%s: Created = %t, Discard set = %t; want %t for both", id, src.Created, src.Discard != nil, isNew)
		}
		if src.Shard == nil {
			t.Fatalf("%s: no shard", id)
		}
	}
	if snap, err := srcs[0].Shard.ExportSnapshot(ctx); err != nil || len(snap) == 0 {
		t.Errorf("ExportSnapshot of acme = %d bytes, %v; want its shard", len(snap), err)
	}
	if err := srcs[1].Discard(ctx); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	log.want(t, []string{"beta"}, []string{"beta"})
}

// TestTenantShardSources_OptionalHooks lists an existing tenant without any
// hook: its unit is its shard alone.
func TestTenantShardSources_OptionalHooks(t *testing.T) {
	srcs, err := TenantShardSources(context.Background(), nil, []string{"acme"}, nil, TenantUnitHooks{})
	if err != nil || len(srcs) != 1 {
		t.Fatalf("TenantShardSources = %d sources, %v; want one", len(srcs), err)
	}
	if src := srcs[0]; src.Shard == nil || src.Store != nil || src.Catalog != nil || src.Unit.Databases != nil || src.Created {
		t.Errorf("source without hooks = %+v; want the shard part only", src)
	}
}

// TestTenantShardSources_FailureLeavesNoCreatedTenant fails a call at each
// step after it created tenants: every one of them is removed, also when the
// failure is a cancelled context, and one that cannot be is in the error.
func TestTenantShardSources_FailureLeavesNoCreatedTenant(t *testing.T) {
	errBoom := errors.New("boom")
	errStuck := errors.New("stuck")
	failFor := func(id string) error {
		if id == "gamma" {
			return errBoom
		}
		return nil
	}
	for _, tc := range []struct {
		name      string
		op        string
		set       func(h *TenantUnitHooks, cancel context.CancelFunc)
		discarded []string
		also      error
	}{
		{
			// A failed Create cleans up behind itself.
			name: "create", op: "create", discarded: []string{"beta"},
			set: func(h *TenantUnitHooks, _ context.CancelFunc) {
				create := h.Create
				h.Create = func(ctx context.Context, u service.BackupUnit) error {
					return errors.Join(failFor(u.TenantID), create(ctx, u))
				}
			},
		},
		{
			name: "home store", op: "home-store", discarded: []string{"gamma", "beta"},
			set: func(h *TenantUnitHooks, cancel context.CancelFunc) {
				h.Home = func(_ context.Context, id string) (storage.Storage, error) {
					if id == "gamma" {
						cancel()
					}
					return memory.NewStorage(), failFor(id)
				}
			},
		},
		{
			name: "databases", op: "list-databases", discarded: []string{"gamma", "beta"},
			set: func(h *TenantUnitHooks, _ context.CancelFunc) {
				h.Databases = func(_ context.Context, id string) ([]string, error) { return nil, failFor(id) }
			},
		},
		{
			name: "discard", op: "list-databases", discarded: []string{"beta"}, also: errStuck,
			set: func(h *TenantUnitHooks, _ context.CancelFunc) {
				h.Databases = func(_ context.Context, id string) ([]string, error) { return nil, failFor(id) }
				discard := h.Discard
				h.Discard = func(ctx context.Context, id string) error {
					if id == "gamma" {
						return errStuck
					}
					return discard(ctx, id)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var log tenantLog
			hooks := log.hooks(mapRecords{})
			tc.set(&hooks, cancel)
			srcs, err := TenantShardSources(ctx, nil, []string{"acme"}, tenantUnits("beta", "gamma"), hooks)
			var the *TenantHostError
			if !errors.Is(err, errBoom) || !errors.As(err, &the) || the.TenantID != "gamma" || the.Op != tc.op {
				t.Fatalf("TenantShardSources = %v; want %q failing for gamma with %v", err, tc.op, errBoom)
			}
			if tc.also != nil && !errors.Is(err, tc.also) {
				t.Errorf("TenantShardSources = %v; want the failed removal %v in it", err, tc.also)
			}
			if srcs != nil {
				t.Errorf("a failed call returned %d sources", len(srcs))
			}
			log.want(t, []string{"beta", "gamma"}, tc.discarded)
		})
	}
}

// TestTenantShardSources_RefusesExistingTenantWithoutItsParts fails the
// listing of an existing tenant whose parts cannot be read, rather than
// leaving one out of its unit.
func TestTenantShardSources_RefusesExistingTenantWithoutItsParts(t *testing.T) {
	errBoom := errors.New("boom")
	for name, tc := range map[string]struct {
		hooks TenantUnitHooks
		want  error
	}{
		"home store unreadable": {TenantUnitHooks{Home: func(context.Context, string) (storage.Storage, error) { return nil, errBoom }}, errBoom},
		"no home store":         {TenantUnitHooks{Home: func(context.Context, string) (storage.Storage, error) { return nil, nil }}, errTenantHomeStoreMissing},
		"databases unreadable":  {TenantUnitHooks{Databases: func(context.Context, string) ([]string, error) { return nil, errBoom }}, errBoom},
	} {
		t.Run(name, func(t *testing.T) {
			srcs, err := TenantShardSources(context.Background(), nil, []string{"acme"}, nil, tc.hooks)
			var the *TenantHostError
			if !errors.Is(err, tc.want) || !errors.As(err, &the) || the.TenantID != "acme" || srcs != nil {
				t.Fatalf("TenantShardSources = %v, %v; want %v for acme", srcs, err, tc.want)
			}
		})
	}
}

// TestTenantShardSources_CatalogFromRecords checks that every unit's catalog
// part is the tenant's own record, and that a node without a catalog lists
// its tenants without one.
func TestTenantShardSources_CatalogFromRecords(t *testing.T) {
	ctx := context.Background()
	records := mapRecords{"acme": []byte("rec-acme"), "other": []byte("rec-other")}
	var log tenantLog
	srcs, err := TenantShardSources(ctx, nil, []string{"acme"}, tenantUnits("beta"), log.hooks(records))
	if err != nil || len(srcs) != 2 {
		t.Fatalf("TenantShardSources = %d sources, %v; want 2", len(srcs), err)
	}
	if rec, err := srcs[0].Catalog.ReadRecord(ctx); err != nil || string(rec) != "rec-acme" {
		t.Errorf("ReadRecord of acme = %q, %v", rec, err)
	}
	if rec, err := srcs[1].Catalog.ReadRecord(ctx); err != nil || rec != nil {
		t.Errorf("ReadRecord of the new tenant = %q, %v; want none", rec, err)
	}
	if err := srcs[1].Catalog.RestoreRecord(ctx, []byte("rec-beta")); err != nil {
		t.Fatalf("RestoreRecord: %v", err)
	}
	want := mapRecords{"acme": []byte("rec-acme"), "other": []byte("rec-other"), "beta": []byte("rec-beta")}
	if !reflect.DeepEqual(records, want) {
		t.Errorf("catalog = %q, want %q", records, want)
	}

	srcs, err = TenantShardSources(ctx, nil, []string{"acme"}, nil, TenantUnitHooks{})
	if err != nil || len(srcs) != 1 {
		t.Fatalf("TenantShardSources without records = %d sources, %v", len(srcs), err)
	}
	if srcs[0].Catalog != nil {
		t.Error("a node without a tenant catalog gave the unit a catalog part")
	}
}

// TestTenantShardSources_RefusesLiveTenantIDBeforeCreate restores a tenant
// under an ID the catalog already holds: it is refused before anything is
// created, and the record of another tenant does not count.
func TestTenantShardSources_RefusesLiveTenantIDBeforeCreate(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		held         string
		bootImported func(string) bool
		refused      bool
	}{
		"another record":                  {held: "live", refused: true},
		"the same record online":          {held: "rec-beta", refused: true},
		"the same record, tenant existed": {held: "rec-beta", bootImported: func(string) bool { return false }, refused: true},
		"another record at boot":          {held: "live", bootImported: func(string) bool { return true }, refused: true},
		"the boot restore's own record":   {held: "rec-beta", bootImported: func(id string) bool { return id == "beta" }},
	} {
		t.Run(name, func(t *testing.T) {
			var log tenantLog
			hooks := log.hooks(mapRecords{"beta": []byte(tc.held)})
			hooks.BootImported = tc.bootImported
			_, err := TenantShardSources(ctx, nil, nil, tenantUnits("beta"), hooks)
			if !tc.refused {
				if err != nil {
					t.Fatalf("TenantShardSources: %v", err)
				}
				log.want(t, []string{"beta"}, nil)
				return
			}
			var notEmpty *service.RestoreTargetNotEmptyError
			if want := tenantUnits("beta")[0].Name(); !errors.As(err, &notEmpty) || notEmpty.Unit != want {
				t.Fatalf("TenantShardSources = %v; want a RestoreTargetNotEmptyError for %s", err, want)
			}
			log.want(t, nil, nil)
		})
	}

	var log tenantLog
	if _, err := TenantShardSources(ctx, nil, nil, tenantUnits("beta"), log.hooks(mapRecords{"beta2": []byte("x")})); err != nil {
		t.Fatalf("a record of another tenant refused the restore: %v", err)
	}
	log.want(t, []string{"beta"}, nil)
}

// TestTenantShardSources_RefusesCreateItCannotCheckOrUndo refuses a new
// tenant before creating it when the target cannot tell that its ID is free
// or could not remove it again.
func TestTenantShardSources_RefusesCreateItCannotCheckOrUndo(t *testing.T) {
	errBoom := errors.New("boom")
	for name, tc := range map[string]struct {
		set  func(h *TenantUnitHooks, u *service.BackupUnit)
		want error
	}{
		"no create":  {func(h *TenantUnitHooks, _ *service.BackupUnit) { h.Create = nil }, errTenantCreateUnsupported},
		"no discard": {func(h *TenantUnitHooks, _ *service.BackupUnit) { h.Discard = nil }, errTenantCreateUnsupported},
		"no catalog": {func(h *TenantUnitHooks, _ *service.BackupUnit) { h.Records = nil }, errTenantCreateUnsupported},
		"unreadable catalog": {func(h *TenantUnitHooks, _ *service.BackupUnit) {
			h.Records = &faultyRecords{read: func(string) ([]byte, error) { return nil, errBoom }}
		}, errBoom},
		"no tenant ID": {func(_ *TenantUnitHooks, u *service.BackupUnit) { u.TenantID = "" }, tenant.ErrEmptyTenantID},
		"shared store": {func(_ *TenantUnitHooks, u *service.BackupUnit) { u.SharedStore = true }, errTenantUnitSharedStore},
	} {
		t.Run(name, func(t *testing.T) {
			var log tenantLog
			hooks := log.hooks(mapRecords{})
			units := tenantUnits("beta")
			tc.set(&hooks, &units[0])
			var the *TenantHostError
			if _, err := TenantShardSources(context.Background(), nil, nil, units, hooks); !errors.Is(err, tc.want) || !errors.As(err, &the) {
				t.Fatalf("TenantShardSources = %v; want a *TenantHostError with %v", err, tc.want)
			}
			log.want(t, nil, nil)
		})
	}
}

// TestTenantUnitCatalog_CreateRecordRefusesAHeldID creates a record under an
// ID the catalog holds one for, already or by a write that wins the race: the
// record there stays and the create is refused. Only the record this boot
// restore imported itself is accepted.
func TestTenantUnitCatalog_CreateRecordRefusesAHeldID(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		held string
		boot bool
		want error
	}{
		"another record":         {held: "live", want: service.ErrUnitRecordHeld},
		"the same record":        {held: "rec", want: service.ErrUnitRecordHeld},
		"another record at boot": {held: "live", boot: true, want: service.ErrUnitRecordHeld},
		"imported at boot":       {held: "rec", boot: true},
	} {
		t.Run(name, func(t *testing.T) {
			records := mapRecords{"beta": []byte(tc.held)}
			c := &tenantUnitCatalog{records: records, tenantID: "beta", bootImported: tc.boot}
			if err := c.CreateRecord(ctx, []byte("rec")); !errors.Is(err, tc.want) {
				t.Fatalf("CreateRecord = %v, want %v", err, tc.want)
			}
			if err := c.RemoveRecord(ctx); !errors.Is(err, errTenantRecordNotWritten) {
				t.Errorf("RemoveRecord of a record not written = %v, want %v", err, errTenantRecordNotWritten)
			}
			if got := string(records["beta"]); got != tc.held {
				t.Errorf("record = %q, want %q kept", got, tc.held)
			}
		})
	}

	records := mapRecords{}
	c := &tenantUnitCatalog{tenantID: "beta", records: &faultyRecords{
		mapRecords: records,
		restore: func(id string, _ []byte) error {
			records[id] = []byte("racer")
			return nil
		},
	}}
	if err := c.CreateRecord(ctx, []byte("rec")); !errors.Is(err, service.ErrUnitRecordHeld) {
		t.Fatalf("CreateRecord that lost the race = %v, want %v", err, service.ErrUnitRecordHeld)
	}
	if err := c.RemoveRecord(ctx); !errors.Is(err, tenant.ErrConcurrentUpdate) {
		t.Errorf("RemoveRecord of the racer's record = %v, want %v", err, tenant.ErrConcurrentUpdate)
	}
	if got := string(records["beta"]); got != "racer" {
		t.Errorf("record = %q, want the racer's", got)
	}
}

// TestTenantUnitCatalog_Failures checks that a create whose write or check
// fails says so, and that the record it may have left can still be removed.
func TestTenantUnitCatalog_Failures(t *testing.T) {
	ctx := context.Background()
	errBoom := errors.New("boom")

	unread := &tenantUnitCatalog{tenantID: "beta", records: &faultyRecords{
		mapRecords: mapRecords{},
		read:       func(string) ([]byte, error) { return nil, errBoom },
		restore: func(string, []byte) error {
			t.Error("a record was written though the catalog could not be read")
			return nil
		},
	}}
	var the *TenantHostError
	if err := unread.CreateRecord(ctx, []byte("rec")); !errors.Is(err, errBoom) || !errors.As(err, &the) || the.TenantID != "beta" {
		t.Errorf("CreateRecord on an unreadable catalog = %v, want %v for beta", err, errBoom)
	}

	gone := &tenantUnitCatalog{tenantID: "beta", records: &faultyRecords{
		mapRecords: mapRecords{},
		restore:    func(string, []byte) error { return nil },
	}}
	if err := gone.CreateRecord(ctx, []byte("rec")); !errors.Is(err, errTenantRecordGone) {
		t.Errorf("CreateRecord of a record that did not stay = %v, want %v", err, errTenantRecordGone)
	}

	// The write commits and its answer is lost.
	records := mapRecords{}
	lost := &tenantUnitCatalog{tenantID: "beta", records: &faultyRecords{
		mapRecords: records,
		restore: func(id string, record []byte) error {
			records[id] = bytes.Clone(record)
			return errBoom
		},
	}}
	if err := lost.CreateRecord(ctx, []byte("rec")); !errors.Is(err, errBoom) || !errors.As(err, &the) || the.Op != "restore-record" {
		t.Fatalf("CreateRecord with a lost answer = %v, want %v", err, errBoom)
	}
	if err := lost.RemoveRecord(ctx); err != nil || len(records) != 0 {
		t.Errorf("RemoveRecord = %v with %q left; want the record gone", err, records)
	}

	// The write commits and the check after it fails.
	reads := 0
	unchecked := &tenantUnitCatalog{tenantID: "beta", records: &faultyRecords{
		mapRecords: records,
		read: func(string) ([]byte, error) {
			if reads++; reads > 1 {
				return nil, errBoom
			}
			return nil, nil
		},
	}}
	if err := unchecked.CreateRecord(ctx, []byte("rec")); !errors.Is(err, errBoom) {
		t.Fatalf("CreateRecord with a failed check = %v, want %v", err, errBoom)
	}
	if err := unchecked.RemoveRecord(ctx); err != nil || len(records) != 0 {
		t.Errorf("RemoveRecord = %v with %q left; want the record gone", err, records)
	}
}

// TestTenantUnitCatalog_OnATenantService moves a record between the catalogs
// of two tenant services and takes it back: the target serves the tenant in
// between, and a record another write has replaced stays.
func TestTenantUnitCatalog_OnATenantService(t *testing.T) {
	ctx := context.Background()
	newService := func() tenant.TenantServicer {
		svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), volTestLogger())
		if err != nil {
			t.Fatalf("NewKVTenantService: %v", err)
		}
		return svc
	}
	source, target := newService(), newService()
	if _, err := source.CreateTenant(ctx, "acme", "Acme", "", tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	record, err := (&tenantUnitCatalog{records: source.(TenantCatalogRecords), tenantID: "acme"}).ReadRecord(ctx)
	if err != nil || len(record) == 0 {
		t.Fatalf("ReadRecord = %q, %v; want the record", record, err)
	}

	c := &tenantUnitCatalog{records: target.(TenantCatalogRecords), tenantID: "acme"}
	if err := c.CreateRecord(ctx, record); err != nil {
		t.Fatalf("CreateRecord: %v", err)
	}
	if info, err := target.GetTenant(ctx, "acme"); err != nil || info.Name != "Acme" {
		t.Fatalf("GetTenant after the create = %+v, %v", info, err)
	}
	if err := c.RemoveRecord(ctx); err != nil {
		t.Fatalf("RemoveRecord: %v", err)
	}
	if rec, err := c.ReadRecord(ctx); err != nil || rec != nil {
		t.Fatalf("ReadRecord after the removal = %q, %v; want none", rec, err)
	}

	restored := &tenantUnitCatalog{records: target.(TenantCatalogRecords), tenantID: "acme"}
	if err := restored.RestoreRecord(ctx, record); err != nil {
		t.Fatalf("RestoreRecord: %v", err)
	}
	if err := restored.RemoveRecord(ctx); err != nil {
		t.Fatalf("RemoveRecord of a restored record: %v", err)
	}
	if rec, err := c.ReadRecord(ctx); err != nil || rec != nil {
		t.Fatalf("ReadRecord after the second removal = %q, %v; want none", rec, err)
	}

	if err := c.CreateRecord(ctx, record); err != nil {
		t.Fatalf("second CreateRecord: %v", err)
	}
	if _, err := target.UpdateTenant(ctx, "acme", tenant.TenantPatch{Name: "Renamed"}); err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	if err := c.RemoveRecord(ctx); !errors.Is(err, tenant.ErrConcurrentUpdate) {
		t.Errorf("RemoveRecord of a replaced record = %v, want %v", err, tenant.ErrConcurrentUpdate)
	}
	if info, err := target.GetTenant(ctx, "acme"); err != nil || info.Name != "Renamed" {
		t.Errorf("GetTenant after the refused removal = %+v, %v; want the renamed tenant", info, err)
	}
}
