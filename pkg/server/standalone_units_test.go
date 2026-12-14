package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	qerrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

type nopFencer struct{}

func (nopFencer) Fence(context.Context) (func(), error) { return func() {}, nil }

// kvOver is the KV service of an MVCC engine built over stg, the way the
// standalone node builds its system data plane over its system store.
func kvOver(t *testing.T, stg storage.Storage) service.KVServicer {
	t.Helper()
	eng, err := engine.NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return service.NewKVService(host, 1)
}

// TestStandaloneUnits_SystemDatabaseSelectionReadsMVCCKeys: the system
// store is the raw storage beneath the MVCC engine, whose records encode
// the logical key; a database selection captures and restores the data
// revisions and meta records of the selected database's keys, readable
// through an engine over the restored store, and nothing of another.
func TestStandaloneUnits_SystemDatabaseSelectionReadsMVCCKeys(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	kv := kvOver(t, srcStore)
	db1 := string(SystemDatabasePrefix("db1")[0])
	db2 := string(SystemDatabasePrefix("db2")[0])
	for _, put := range [][2]string{{db1 + "a", "a1"}, {db1 + "a", "a2"}, {db1 + "b", "b1"}, {db2 + "a", "other"}} {
		if err := kv.Put(ctx, put[0], []byte(put[1])); err != nil {
			t.Fatalf("Put %s: %v", put[0], err)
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

	restored := kvOver(t, dstStore)
	for key, want := range map[string]string{db1 + "a": "a2", db1 + "b": "b1"} {
		got, err := restored.Get(ctx, key)
		if err != nil || string(got) != want {
			t.Fatalf("Get %s = %q, %v; want %q", key, got, err, want)
		}
	}
	keys, err := restored.ListAll(ctx, db1)
	if err != nil {
		t.Fatalf("ListAll db1: %v", err)
	}
	sort.Strings(keys)
	if len(keys) != 2 || keys[0] != db1+"a" || keys[1] != db1+"b" {
		t.Fatalf("db1 keys = %q, want a and b", keys)
	}
	if got, err := restored.Get(ctx, db2+"a"); err == nil {
		t.Fatalf("db2's key was restored: %q", got)
	}
	if keys, err := restored.ListAll(ctx, db2); err != nil || len(keys) != 0 {
		t.Fatalf("db2 keys = %q, %v; want none", keys, err)
	}
}

// servicesOver opens a fresh engine over stg and returns its KV and index
// services, as the node composes them.
func servicesOver(t *testing.T, stg storage.Storage) (service.KVServicer, service.IndexServicer) {
	t.Helper()
	eng, err := engine.NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return service.NewKVService(host, 1), service.NewIndexService(host, 1)
}

// seedDatabase writes one KV key, one time-series point with its retention
// policy and one secondary index over the KV key into database db of the
// system unit, the way the node's services lay them out.
func seedDatabase(t *testing.T, stg storage.Storage, db string) {
	t.Helper()
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, db)
	kv, idx := servicesOver(t, stg)
	if err := idx.CreateIndex(ctx, ns+"byname", "name", index.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex %s: %v", db, err)
	}
	if err := kv.Put(ctx, ns+"u1", []byte(`{"name":"alice"}`)); err != nil {
		t.Fatalf("Put %s: %v", db, err)
	}
	if keys, err := idx.Query(ctx, ns+"byname", []byte("alice")); err != nil || len(keys) != 1 {
		t.Fatalf("source index %s byname alice = %q, %v", db, keys, err)
	}
	ts, err := timeseries.New(stg)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	batch := stg.Batch()
	point := &timeseries.DataPoint{Metric: ns + "cpu", Value: 42, Timestamp: time.Unix(1000, 0).UTC()}
	if err := ts.WritePoint(batch, point); err != nil {
		t.Fatalf("WritePoint: %v", err)
	}
	if err := ts.SetRetentionPolicy(batch, ns+"cpu", &timeseries.RetentionPolicy{Duration: time.Hour}); err != nil {
		t.Fatalf("SetRetentionPolicy: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

// assertDatabaseRestored checks that database db's KV key, time-series point,
// retention policy and secondary index all answer on stg, and that database
// other left nothing behind.
func assertDatabaseRestored(t *testing.T, stg storage.Storage, db, other string) {
	t.Helper()
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, db)
	kv, idx := servicesOver(t, stg)
	if got, err := kv.Get(ctx, ns+"u1"); err != nil || string(got) != `{"name":"alice"}` {
		t.Fatalf("Get %s u1 = %q, %v", db, got, err)
	}
	keys, err := idx.Query(ctx, ns+"byname", []byte("alice"))
	if err != nil || len(keys) != 1 || string(keys[0]) != ns+"u1" {
		t.Fatalf("index %s byname alice = %q, %v; want the u1 key", db, keys, err)
	}
	ts, err := timeseries.New(stg)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	points, err := ts.Query(ns+"cpu", time.Unix(0, 1), time.Unix(2000, 0))
	if err != nil || len(points) != 1 || points[0].Value != 42 {
		t.Fatalf("timeseries %s cpu = %+v, %v; want one point 42", db, points, err)
	}
	policy, err := ts.GetRetentionPolicy(ns + "cpu")
	if err != nil || policy.Duration != time.Hour {
		t.Fatalf("retention %s cpu = %+v, %v; want 1h", db, policy, err)
	}
	otherNS := tenant.ComposeNamespace(tenantid.System, other)
	if got, err := kv.Get(ctx, otherNS+"u1"); err == nil {
		t.Fatalf("%s's key was restored: %q", other, got)
	}
	if points, err := ts.Query(otherNS+"cpu", time.Unix(0, 1), time.Unix(2000, 0)); err != nil || len(points) != 0 {
		t.Fatalf("%s's points were restored: %+v, %v", other, points, err)
	}
	if policy, err := ts.GetRetentionPolicy(otherNS + "cpu"); err != nil || policy.Duration != 0 {
		t.Fatalf("%s's retention was restored: %+v, %v", other, policy, err)
	}
	if _, err := idx.Query(ctx, otherNS+"byname", []byte("alice")); err == nil {
		t.Fatalf("%s's index was restored", other)
	}
}

// TestStandaloneUnits_DatabaseSelectionKeepsTimeseriesAndIndexes pins Codex
// round 5: a --database backup, and a full backup restored with --database
// selection, carry the database's time-series points, retention policies and
// secondary indexes (written raw beside the MVCC engine), not only its KV keys.
func TestStandaloneUnits_DatabaseSelectionKeepsTimeseriesAndIndexes(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	seedDatabase(t, srcStore, "db1")
	seedDatabase(t, srcStore, "db2")
	src := NewStandaloneUnits([]string{"db1", "db2"})
	src.AttachSystem(srcStore, nopFencer{})
	selected := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}

	t.Run("database backup", func(t *testing.T) {
		capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{selected})
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		dstStore := memory.NewStorage()
		dst := NewStandaloneUnits([]string{"db1", "db2"})
		dst.AttachSystem(dstStore, nopFencer{})
		if err := dst.Provider("").RestoreUnit(ctx, selected, capture.Units[0].Data); err != nil {
			t.Fatalf("RestoreUnit: %v", err)
		}
		assertDatabaseRestored(t, dstStore, "db1", "db2")
	})

	t.Run("full backup restored with database selection", func(t *testing.T) {
		whole := service.BackupUnit{Kind: service.BackupUnitSystem}
		capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{whole})
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		dstStore := memory.NewStorage()
		dst := NewStandaloneUnits([]string{"db1", "db2"})
		dst.AttachSystem(dstStore, nopFencer{})
		if err := dst.Provider("").RestoreUnit(ctx, selected, capture.Units[0].Data); err != nil {
			t.Fatalf("RestoreUnit: %v", err)
		}
		assertDatabaseRestored(t, dstStore, "db1", "db2")
	})
}

// dedicatedListing is a database service whose tenant lists one database
// on a dedicated local store beside a shared one, a raft one with a data
// directory and a barrier-less one with a data directory.
type dedicatedListing struct {
	service.DatabaseServicer
}

func (dedicatedListing) ListForTenant(context.Context) ([]database.DatabaseInfo, error) {
	on := &database.DatabaseBarrierConfig{Enabled: true}
	return []database.DatabaseInfo{
		{Name: "db1", Backend: database.BackendPebble},
		{Name: "vault", Backend: database.BackendPebble, DataDir: "/data/vault", Barrier: on},
		{Name: "replicated", Backend: database.BackendRaft, DataDir: "/data/r", Barrier: on},
		{Name: "plain", Backend: database.BackendPebble, DataDir: "/data/p"},
	}, nil
}

func TestStandaloneUnits_DedicatedStoreDatabaseIsRefused(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	seedDatabase(t, srcStore, "db1")
	src := NewStandaloneUnits([]string{"db1", "vault"})
	src.AttachSystem(srcStore, nopFencer{})
	src.AttachDedicated(DedicatedDatabaseLister(dedicatedListing{}))

	refused := func(t *testing.T, err error) {
		t.Helper()
		var create *service.BackupCreateError
		var dedicated *service.BackupDedicatedStoreError
		if !errors.As(err, &create) || !errors.As(err, &dedicated) {
			t.Fatalf("err = %v, want a BackupCreateError wrapping BackupDedicatedStoreError", err)
		}
		if dedicated.Database != "vault" {
			t.Fatalf("refused database = %q, want vault", dedicated.Database)
		}
	}
	whole := service.BackupUnit{Kind: service.BackupUnitSystem}
	named := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"vault"}}
	selected := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}

	t.Run("whole backup", func(t *testing.T) {
		_, err := src.Provider("").Capture(ctx, []service.BackupUnit{whole})
		refused(t, err)
	})
	t.Run("backup naming the database", func(t *testing.T) {
		_, err := src.Provider("").Capture(ctx, []service.BackupUnit{named})
		refused(t, err)
	})
	t.Run("another database", func(t *testing.T) {
		capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{selected})
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		dstStore := memory.NewStorage()
		dst := NewStandaloneUnits([]string{"db1", "vault"})
		dst.AttachSystem(dstStore, nopFencer{})
		dst.AttachDedicated(DedicatedDatabaseLister(dedicatedListing{}))
		if err := dst.Provider("").RestoreUnit(ctx, selected, capture.Units[0].Data); err != nil {
			t.Fatalf("RestoreUnit: %v", err)
		}
		refused(t, dst.Provider("").RestoreUnit(ctx, named, capture.Units[0].Data))
	})
}

// onFence is the system unit's real write fence (the node's LocalBackend)
// that runs fenced once the fence is held.
type onFence struct {
	host    *backend.LocalBackend
	once    sync.Once
	fenced  func()
	entered chan struct{}
}

func (f *onFence) Fence(ctx context.Context) (func(), error) {
	release, err := f.host.Fence(ctx)
	if err != nil {
		return nil, err
	}
	f.once.Do(func() {
		close(f.entered)
		f.fenced()
	})
	return release, nil
}

// TestStandaloneUnits_RestoreHoldsTheWriteFence pins Codex round 5 finding 3:
// a system-database write that starts while an online --database restore
// holds the system unit blocks on the node's write fence until the restore
// has committed its import, then lands after the restored data; the import
// never overwrites it.
func TestStandaloneUnits_RestoreHoldsTheWriteFence(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	srcKV := kvOver(t, srcStore)
	db1 := string(SystemDatabasePrefix("db1")[0])
	for _, put := range [][2]string{{db1 + "a", "a1"}, {db1 + "b", "b1"}} {
		if err := srcKV.Put(ctx, put[0], []byte(put[1])); err != nil {
			t.Fatalf("Put %s: %v", put[0], err)
		}
	}
	src := NewStandaloneUnits([]string{"db1"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dstStore := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(dstStore)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	dstKV := service.NewKVService(host, 1)
	type landed struct {
		err         error
		sawRestored bool
	}
	wrote := make(chan landed, 1)
	fence := &onFence{host: host, entered: make(chan struct{})}
	fence.fenced = func() {
		// The restore holds the fence and has not checked or imported yet.
		go func() {
			perr := dstKV.Put(ctx, db1+"live", []byte("live"))
			got, gerr := dstKV.Get(ctx, db1+"a")
			wrote <- landed{err: perr, sawRestored: gerr == nil && string(got) == "a1"}
		}()
	}
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, fence)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	select {
	case <-fence.entered:
	default:
		t.Fatal("the restore never took the write fence")
	}
	w := <-wrote
	if w.err != nil {
		t.Fatalf("concurrent Put: %v", w.err)
	}
	if !w.sawRestored {
		t.Fatal("the concurrent write landed before the restore committed its import")
	}
	for key, want := range map[string]string{db1 + "a": "a1", db1 + "b": "b1", db1 + "live": "live"} {
		got, err := dstKV.Get(ctx, key)
		if err != nil || string(got) != want {
			t.Fatalf("Get %s = %q, %v; want %q", key, got, err, want)
		}
	}
}

// persistedRevision reads the MVCC revision counter stored in stg.
func persistedRevision(t *testing.T, stg storage.Storage) int64 {
	t.Helper()
	val, err := stg.Get(mvcc.RevisionKey())
	if err != nil || val == nil {
		t.Fatalf("revision key = %v, %v", val, err)
	}
	rev, err := mvcc.DecodeRevision(val)
	if err != nil {
		t.Fatalf("DecodeRevision: %v", err)
	}
	return rev
}

func TestStandaloneUnits_DatabaseRestoreAdvancesTheRevisionWatermark(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	srcKV := kvOver(t, srcStore)
	db1 := string(SystemDatabasePrefix("db1")[0])
	for i := 0; i < 5; i++ {
		if err := srcKV.Put(ctx, db1+"a", []byte{byte('0' + i)}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	restoredTop := persistedRevision(t, srcStore)
	src := NewStandaloneUnits([]string{"db1"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	// The target engine runs with a counter below every restored record.
	dstStore := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(dstStore)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	dstKV := service.NewKVService(host, 1)
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, host)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	if got := persistedRevision(t, dstStore); got < restoredTop {
		t.Fatalf("persisted counter after restore = %d, want >= %d (a reopened engine would reissue restored revisions)", got, restoredTop)
	}
	if got, err := dstKV.Get(ctx, db1+"a"); err != nil || string(got) != "4" {
		t.Fatalf("Get restored = %q, %v", got, err)
	}
	if err := dstKV.Put(ctx, db1+"next", []byte("n")); err != nil {
		t.Fatalf("Put after restore: %v", err)
	}
	if got := persistedRevision(t, dstStore); got <= restoredTop {
		t.Fatalf("revision of the first write after restore = %d, want > %d", got, restoredTop)
	}
	if got, err := dstKV.Get(ctx, db1+"a"); err != nil || string(got) != "4" {
		t.Fatalf("Get restored after a new write = %q, %v", got, err)
	}
}

// TestStandaloneUnits_OnlineRestoreLoadsRestoredIndexes pins that a database
// restored onto a running engine brings its index definitions into the
// engine at once: without a restart, a query on the restored unique index
// returns the restored entry and a write duplicating its value is refused.
func TestStandaloneUnits_OnlineRestoreLoadsRestoredIndexes(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, "db1")
	srcStore := memory.NewStorage()
	srcKV, srcIdx := servicesOver(t, srcStore)
	if err := srcIdx.CreateIndex(ctx, ns+"byname", "name", index.IndexConfig{Unique: true, CaseSensitive: true}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if err := srcKV.Put(ctx, ns+"u1", []byte(`{"name":"alice"}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	src := NewStandaloneUnits([]string{"db1"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dstStore := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(dstStore)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	dstKV, dstIdx := service.NewKVService(host, 1), service.NewIndexService(host, 1)
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, host)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	if keys, err := dstIdx.Query(ctx, ns+"byname", []byte("alice")); err != nil || len(keys) != 1 {
		t.Fatalf("restored index byname alice = %q, %v; want the restored key", keys, err)
	}
	if err := dstKV.Put(ctx, ns+"u2", []byte(`{"name":"alice"}`)); err == nil {
		t.Fatal("a write duplicating a restored unique value was accepted")
	}
	if err := dstKV.Put(ctx, ns+"u3", []byte(`{"name":"bob"}`)); err != nil {
		t.Fatalf("Put of a new value: %v", err)
	}
}

// A tenant registered after the boot restore began is one the restore
// creates, never an existing target tenant.
func TestStandaloneUnits_BeginBootRestoreRecordsPresentTenants(t *testing.T) {
	units := NewStandaloneUnits(nil)
	units.BeginBootRestore([]string{"acme"})
	if _, ok := units.restoring["acme"]; !ok {
		t.Fatal("a tenant present at the start was not recorded")
	}
	if _, ok := units.restoring["globex"]; ok {
		t.Fatal("an absent tenant was recorded as present")
	}
	units.EndBootRestore()
	if units.restoring != nil {
		t.Fatal("EndBootRestore kept the record")
	}
}

// systemStoreCatalog keeps tenant records where a node's tenant catalog
// does: under __sys:tenants/ in the system store, through its MVCC engine.
type systemStoreCatalog struct {
	t   *testing.T
	stg storage.Storage
}

func (c systemStoreCatalog) TenantRecord(ctx context.Context, id string) ([]byte, error) {
	got, err := kvOver(c.t, c.stg).Get(ctx, "__sys:tenants/"+id)
	if err != nil {
		var missing *service.KeyNotFoundError
		if qerrors.IsNotFound(err) || errors.Is(err, storage.ErrKeyNotFound) || errors.As(err, &missing) {
			return nil, nil
		}
		return nil, err
	}
	return got, nil
}

func (c systemStoreCatalog) RestoreTenantRecord(ctx context.Context, id string, record []byte) error {
	if rec, err := c.TenantRecord(ctx, id); err != nil || rec != nil {
		return err
	}
	return kvOver(c.t, c.stg).Put(ctx, "__sys:tenants/"+id, record)
}

// A full boot restore imports the system unit, which carries the tenant
// catalog, before its tenant units: a tenant phase meeting the record its
// own system phase brought back restores the tenant onto the empty target.
// An online restore meeting the same record still refuses it.
func TestStandaloneUnits_BootRestoreTakesTheCatalogItsSystemPhaseImported(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	record, _ := json.Marshal(tenant.TenantInfo{ID: "acme", Name: "acme", IsolationType: tenant.IsolationBarrier, BarrierAutoUnseal: true})
	if err := kvOver(t, srcStore).Put(ctx, "__sys:tenants/acme", record); err != nil {
		t.Fatalf("Put tenant record: %v", err)
	}
	src.AttachCatalog(systemStoreCatalog{t: t, stg: srcStore})
	tenantKey := tenant.ComposeNamespace("acme", "sales") + "k"
	if err := kvOver(t, srcStore).Put(ctx, tenantKey, []byte("tenant-value")); err != nil {
		t.Fatalf("Put: %v", err)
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

	restore := func(t *testing.T, boot bool) (storage.Storage, error) {
		dst, dstStore, _ := barrierTenantNode(t)
		dst.AttachCatalog(systemStoreCatalog{t: t, stg: dstStore})
		if boot {
			dst.BeginBootRestore(nil)
			defer dst.EndBootRestore()
		}
		if err := dst.Provider("").RestoreUnit(ctx, system.Unit, system.Data); err != nil {
			t.Fatalf("RestoreUnit system: %v", err)
		}
		return dstStore, dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data)
	}

	t.Run("boot", func(t *testing.T) {
		dstStore, err := restore(t, true)
		if err != nil {
			t.Fatalf("boot restore of the tenant unit after its system phase: %v", err)
		}
		if got, err := kvOver(t, dstStore).Get(ctx, tenantKey); err != nil || string(got) != "tenant-value" {
			t.Fatalf("tenant key after the boot restore = %q, %v", got, err)
		}
	})
	t.Run("online", func(t *testing.T) {
		_, err := restore(t, false)
		var notEmpty *service.RestoreTargetNotEmptyError
		if !errors.As(err, &notEmpty) {
			t.Fatalf("online restore over a catalogued tenant = %v; want RestoreTargetNotEmptyError", err)
		}
	})
}

// barrierTenantNode is a standalone node's units over a system store with
// a barrier-isolated tenant registry beside it.
func barrierTenantNode(t *testing.T) (*StandaloneUnits, storage.Storage, *seal.BarrierRegistry) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hosts.CloseAll() })
	stg := memory.NewStorage()
	units := NewStandaloneUnits([]string{"db1"})
	units.AttachSystem(stg, nopFencer{})
	units.AttachTenants(reg, hosts)
	return units, stg, reg
}

// createAutoUnsealBarrierTenant provisions barrier tenant id on a node the
// way a system-managed tenant create does: its barrier registered and
// initialized under the system key, and its catalog record (the TenantInfo
// a create stores) naming its auto-unseal posture.
func createAutoUnsealBarrierTenant(t *testing.T, units *StandaloneUnits, reg *seal.BarrierRegistry, id string) *memTenantCatalog {
	t.Helper()
	ctx := context.Background()
	if _, err := reg.RegisterBarrierTenant(ctx, id, true); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	record, err := json.Marshal(tenant.TenantInfo{
		ID:                id,
		Name:              id,
		IsolationType:     tenant.IsolationBarrier,
		BarrierAutoUnseal: true,
	})
	if err != nil {
		t.Fatalf("marshal tenant record: %v", err)
	}
	cat := newMemTenantCatalog()
	cat.records[id] = record
	units.AttachCatalog(cat)
	return cat
}

// TestStandaloneUnits_BarrierTenantDatabasesTravelWithTheTenantUnit: a
// barrier-isolated tenant's databases live in the shared system store under
// its namespace prefixes. Its tenant unit captures them from there and a
// restore that creates the tenant writes them back there, readable through
// the node's engine; the system unit leaves them out, so restoring it alone
// brings back the system database and nothing of the tenant.
func TestStandaloneUnits_BarrierTenantDatabasesTravelWithTheTenantUnit(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	tenantKey := tenant.ComposeNamespace("acme", "sales") + "k"
	systemKey := string(SystemDatabasePrefix("db1")[0]) + "s"
	kv := kvOver(t, srcStore)
	for key, val := range map[string]string{tenantKey: "tenant-value", systemKey: "system-value"} {
		if err := kv.Put(ctx, key, []byte(val)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}

	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{
		{Kind: service.BackupUnitSystem},
		{Kind: service.BackupUnitTenant, TenantID: "acme"},
	})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if len(capture.Units) != 2 {
		t.Fatalf("captured %d units, want 2", len(capture.Units))
	}
	system, acme := capture.Units[0], capture.Units[1]
	if system.Unit.Kind != service.BackupUnitSystem {
		system, acme = acme, system
	}
	if !acme.Unit.SharedStore {
		t.Fatal("the barrier tenant's unit does not record its databases in the shared store")
	}

	dst, dstStore, _ := barrierTenantNode(t)
	if err := dst.Provider("").RestoreUnit(ctx, system.Unit, system.Data); err != nil {
		t.Fatalf("RestoreUnit system: %v", err)
	}
	// Read through a fresh engine after each restore, as a node opening the
	// restored store does.
	if got, err := kvOver(t, dstStore).Get(ctx, systemKey); err != nil || string(got) != "system-value" {
		t.Fatalf("system key after the system restore = %q, %v", got, err)
	}
	if got, err := kvOver(t, dstStore).Get(ctx, tenantKey); err == nil {
		t.Fatalf("the system unit carried the barrier tenant's key: %q", got)
	}

	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit acme: %v", err)
	}
	if got, err := kvOver(t, dstStore).Get(ctx, tenantKey); err != nil || string(got) != "tenant-value" {
		t.Fatalf("tenant key after the tenant restore = %q, %v; want %q", got, err, "tenant-value")
	}
}

// failingFencer refuses every system fence.
type failingFencer struct{ err error }

func (f failingFencer) Fence(context.Context) (func(), error) { return nil, f.err }

func TestStandaloneUnits_FenceWithoutASystemFencerHoldsOnlyTheTenants(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	units := NewStandaloneUnits(nil)
	units.AttachTenants(nil, hostReg)

	release, err := units.Fence(context.Background())
	if err != nil {
		t.Fatalf("Fence: %v", err)
	}
	if _, ok := hostReg.writes.admit(); ok {
		t.Fatal("a tenant write was admitted while the backup fence is held")
	}
	release()
	done, ok := hostReg.writes.admit()
	if !ok {
		t.Fatal("a tenant write was refused after the backup fence was released")
	}
	done()
}

func TestStandaloneUnits_FailedSystemFenceReleasesTheTenants(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	boom := errors.New("system fence refused")
	units := NewStandaloneUnits(nil)
	units.AttachSystem(memory.NewStorage(), failingFencer{err: boom})
	units.AttachTenants(nil, hostReg)

	if release, err := units.Fence(context.Background()); !errors.Is(err, boom) || release != nil {
		t.Fatalf("Fence with a failing system fencer = %v, release %v; want %v and no release", err, release != nil, boom)
	}
	// The tenant fence the call took first is released again.
	done, ok := hostReg.writes.admit()
	if !ok {
		t.Fatal("tenant writes stay fenced after the system fence failed")
	}
	done()
}

func TestStandaloneUnits_FenceHonoursContextWhileTenantsAreHeld(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	units := NewStandaloneUnits(nil)
	units.AttachTenants(nil, hostReg)

	held, err := hostReg.FenceWrites(context.Background())
	if err != nil {
		t.Fatalf("FenceWrites: %v", err)
	}
	defer held()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := units.Fence(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Fence while another backup holds the tenants = %v; want context.DeadlineExceeded", err)
	}
}

func TestTenantWriteFence_SecondHoldWaitsForTheFirstRelease(t *testing.T) {
	var f tenantWriteFence
	first, err := f.hold(context.Background())
	if err != nil {
		t.Fatalf("first hold: %v", err)
	}

	// A second holder whose context ends while the first holds leaves the
	// fence held by the first.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := f.hold(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second hold under a held fence = %v; want context.DeadlineExceeded", err)
	}
	if _, ok := f.admit(); ok {
		t.Fatal("a write was admitted after a waiting holder gave up")
	}

	// A second holder that waits takes the fence once the first releases.
	got := make(chan error, 1)
	var second func()
	go func() {
		var err error
		second, err = f.hold(context.Background())
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("second hold returned (%v) before the first release", err)
	case <-time.After(20 * time.Millisecond):
	}
	first()
	if err := <-got; err != nil {
		t.Fatalf("second hold after release: %v", err)
	}
	if _, ok := f.admit(); ok {
		t.Fatal("a write was admitted while the second holder holds the fence")
	}
	second()
	done, ok := f.admit()
	if !ok {
		t.Fatal("a write was refused after both holders released")
	}
	done()
}

func TestTenantWriteFence_HoldGivesUpOnAWriteInFlight(t *testing.T) {
	var f tenantWriteFence
	write, ok := f.admit()
	if !ok {
		t.Fatal("admit on an open fence refused")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := f.hold(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("hold while a write is in flight = %v; want context.DeadlineExceeded", err)
	}
	// The abandoned hold left the fence open: new writes are admitted.
	other, ok := f.admit()
	if !ok {
		t.Fatal("a write was refused after the hold gave up")
	}
	other()
	write()
	release, err := f.hold(context.Background())
	if err != nil {
		t.Fatalf("hold after the writes finished: %v", err)
	}
	release()
}

func TestManagerDatabaseOpener_PassesTheManagersRefusalThrough(t *testing.T) {
	m := database.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	open := ManagerDatabaseOpener(m)
	err := open(context.Background(), "acme", "missing")
	if err == nil {
		t.Fatal("opening a database with no catalog attached succeeded")
	}
	_, want := m.Open(context.Background(), "acme", "missing")
	if want == nil || err.Error() != want.Error() {
		t.Fatalf("opener error = %v; want the manager's %v", err, want)
	}
}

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

// TestFencedHost_RefusesProposalsWhileTheFenceIsHeld checks a tenant's
// writers are refused, not queued, while a backup holds the write fence,
// and that a second fence waits for the first and gives up with its ctx.
func TestFencedHost_RefusesProposalsWhileTheFenceIsHeld(t *testing.T) {
	f := &tenantWriteFence{}
	release, err := f.hold(context.Background())
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	h := fencedHost{tenantID: "acme", fence: f}
	if _, err := h.SyncPropose(context.Background(), 1, nil); !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("SyncPropose under the fence = %v; want ErrTenantBackupInProgress", err)
	}
	var mode writemode.Mode
	_, err = h.ProposeWithMode(context.Background(), 1, nil, mode)
	var hostErr *TenantHostError
	if !errors.As(err, &hostErr) || hostErr.TenantID != "acme" || !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("ProposeWithMode under the fence = %v; want a TenantHostError for acme", err)
	}

	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.hold(gaveUp); !errors.Is(err, context.Canceled) {
		t.Fatalf("second hold with ctx done = %v; want context.Canceled", err)
	}
	second := make(chan error, 1)
	go func() {
		r, err := f.hold(context.Background())
		if err == nil {
			r()
		}
		second <- err
	}()
	release()
	if err := <-second; err != nil {
		t.Fatalf("second hold after release: %v", err)
	}
}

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

func TestSystemDatabaseLister_ListsTheDefaultAndEachDatabaseOnce(t *testing.T) {
	dbs := &listingDatabases{infos: []database.DatabaseInfo{{Name: "orders"}, {Name: tenant.DefaultDatabase}, {Name: "accounts"}, {Name: "orders"}}}
	got, err := SystemDatabaseLister(dbs)(context.Background(), "acme")
	if err != nil {
		t.Fatalf("lister: %v", err)
	}
	want := []string{"accounts", "orders", tenant.DefaultDatabase}
	if !reflect.DeepEqual(got, want) {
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

// TestStandaloneTenantBackup_FenceReleasedAtThePin: a tenant capture, whole
// or by database, releases its write fence once the tenant shard's point is
// pinned and streams the export after. A write made as the fence is
// released -- before the export streams -- succeeds and is not in the
// backup; every write before it is.
func TestStandaloneTenantBackup_FenceReleasedAtThePin(t *testing.T) {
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
			before, after := prefix+"before", prefix+"after"
			if err := src.MVCC.Put(ctx, before, []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}

			var wroteErr error
			wrote := false
			fence := service.BackupFenceFunc(func(context.Context) (func(), error) {
				return func() {
					wroteErr = src.MVCC.Put(ctx, after, []byte("v"))
					wrote = true
				}, nil
			})
			hooks := StandaloneTenantHooks(reg, hostReg)
			hooks.Databases = func(context.Context, string) ([]string, error) { return []string{"default"}, nil }
			hooks.Records = mapRecords{"acme": []byte(`{"id":"acme","barrier_auto_unseal":true}`)}
			provider := service.NewLocalUnitProvider(fence, func(ctx context.Context, create []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
				return TenantShardSources(ctx, hostReg, []string{"acme"}, create, hooks)
			}, "")
			unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", Databases: tc.databases}
			capture, err := provider.Capture(ctx, []service.BackupUnit{unit})
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}
			if !wrote || wroteErr != nil {
				t.Fatalf("the write at the fence's release: wrote %v, %v", wrote, wroteErr)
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
			if _, err := getWhenReadable(ctx, t, dst.KV.Get, before); err != nil {
				t.Fatalf("the write before the capture is missing: %v", err)
			}
			if got, err := dst.KV.Get(ctx, after); err == nil {
				t.Fatalf("the write after the capture's point is in the backup: %q", got)
			}
		})
	}
}
