package server

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// leasedNode is a standalone node's system store under an engine with a
// lessor, and the services over it.
type leasedNode struct {
	store  storage.Storage
	lessor *lease.Lessor
	host   *backend.LocalBackend
	mvcc   service.MVCCKVServicer
	leases service.LeaseServicer
}

func newLeasedNode(t *testing.T) *leasedNode {
	t.Helper()
	stg := memory.NewStorage()
	lr := lease.NewLessor()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lr))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return &leasedNode{
		store: stg, lessor: lr, host: host,
		mvcc:   service.NewMVCCKVService(host, 1),
		leases: service.NewLeaseService(host, 1),
	}
}

// TestStandaloneUnits_DatabaseSelectionCarriesItsLeases backs up a system
// database whose key is bound to a lease and restores it online onto a
// node that already holds a lease of the same id: the restored key is bound
// to a lease the running lessor holds, under an id the target had not
// issued, and a lease bound to an unselected database's key stays behind.
func TestStandaloneUnits_DatabaseSelectionCarriesItsLeases(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, "db1")
	other := tenant.ComposeNamespace(tenantid.System, "db2")

	src := newLeasedNode(t)
	l1, err := src.leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.mvcc.PutWithLease(ctx, ns+"k", []byte("v"), l1.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	l2, err := src.leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.mvcc.PutWithLease(ctx, other+"k", []byte("v"), l2.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	units := NewStandaloneUnits([]string{"db1", "db2"})
	units.AttachSystem(src.store, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := units.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dst := newLeasedNode(t)
	held, err := dst.leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if held.ID != l1.ID {
		t.Fatalf("target lease id %d, want %d (the restore must remap a colliding id)", held.ID, l1.ID)
	}
	dstUnits := NewStandaloneUnits([]string{"db1", "db2"})
	dstUnits.AttachSystem(dst.store, dst.host)
	if err := dstUnits.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	got := dst.lessor.LeaseOf([]byte(ns + "k"))
	if got == lease.NoLease {
		t.Fatal("the restored key is bound to no lease")
	}
	if got == held.ID {
		t.Fatalf("the restored key took the target's lease %d", held.ID)
	}
	if _, err := dst.lessor.TimeToLive(got); err != nil {
		t.Fatalf("the running lessor does not hold the restored lease %d: %v", got, err)
	}
	if id := dst.lessor.LeaseOf([]byte(other + "k")); id != lease.NoLease {
		t.Fatalf("an unselected database's binding was restored (lease %d)", id)
	}
	if n := dst.lessor.Count(); n != 2 {
		t.Fatalf("target lessor holds %d leases, want 2 (its own and the restored one)", n)
	}
	next, err := dst.leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant after restore: %v", err)
	}
	if next.ID == got || next.ID == held.ID {
		t.Fatalf("a lease granted after the restore reused id %d", next.ID)
	}
}

// TestStandaloneUnits_DatabaseSelectionRebindsKeyLeaseIDs: a database
// selection's restore rewrites the lease id each restored key's metadata
// carries to the new id its lease took. Before the fix the restored key kept
// its source lease id, which on the target named the target's own lease of
// another database: a client revoking the id it read back deleted that
// database's keys. Revoking the id now deletes only the restored lease's keys.
func TestStandaloneUnits_DatabaseSelectionRebindsKeyLeaseIDs(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, "db1")
	other := tenant.ComposeNamespace(tenantid.System, "db2")

	src := newLeasedNode(t)
	l1, err := src.leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.mvcc.PutWithLease(ctx, ns+"k", []byte("v"), l1.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	units := NewStandaloneUnits([]string{"db1", "db2"})
	units.AttachSystem(src.store, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := units.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	// The target holds a lease of the same id, binding a key of db2.
	dst := newLeasedNode(t)
	held, err := dst.leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if held.ID != l1.ID {
		t.Fatalf("target lease id %d, want %d (the test needs colliding ids)", held.ID, l1.ID)
	}
	if _, err := dst.mvcc.PutWithLease(ctx, other+"k", []byte("theirs"), held.ID); err != nil {
		t.Fatalf("PutWithLease on the target: %v", err)
	}
	dstUnits := NewStandaloneUnits([]string{"db1", "db2"})
	dstUnits.AttachSystem(dst.store, dst.host)
	if err := dstUnits.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	kv, err := dst.mvcc.GetRevision(ctx, ns+"k")
	if err != nil {
		t.Fatalf("GetRevision of the restored key: %v", err)
	}
	bound := dst.lessor.LeaseOf([]byte(ns + "k"))
	if kv.LeaseID != bound {
		t.Fatalf("the restored key reports lease %d, but is bound to lease %d", kv.LeaseID, bound)
	}
	if kv.LeaseID == held.ID {
		t.Fatalf("the restored key reports the target's own lease %d", held.ID)
	}
	if err := dst.leases.Revoke(ctx, kv.LeaseID); err != nil {
		t.Fatalf("Revoke(%d): %v", kv.LeaseID, err)
	}
	if _, err := dst.mvcc.GetRevision(ctx, ns+"k"); err == nil {
		t.Fatal("revoking the restored key's lease left the key")
	}
	if got, err := dst.mvcc.GetRevision(ctx, other+"k"); err != nil || string(got.Value) != "theirs" {
		t.Fatalf("revoking the restored lease touched db2's key: %+v, %v", got, err)
	}
	if _, err := dst.lessor.TimeToLive(held.ID); err != nil {
		t.Fatalf("revoking the restored lease revoked the target's lease %d: %v", held.ID, err)
	}
}

// TestStandaloneUnits_DatabaseSelectionCarriesItsCompactionFloor checks that
// a database selection restored onto a running engine keeps the compaction
// floor the source held for it (round-6 b): a read below the source's floor
// is refused on the target, as it was on the source, and not answered from
// the history the compaction removed; a read above it is served.
func TestStandaloneUnits_DatabaseSelectionCarriesItsCompactionFloor(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace(tenantid.System, "db1")
	key := ns + "k"

	src := newLeasedNode(t)
	var revs []int64
	for _, v := range []string{"v1", "v2", "v3"} {
		kv, err := src.mvcc.PutWithLease(ctx, key, []byte(v), 0)
		if err != nil {
			t.Fatalf("Put %s: %v", v, err)
		}
		revs = append(revs, kv.ModRevision)
	}
	compactor, ok := src.mvcc.(interface {
		CompactPrefix(ctx context.Context, prefix string, revision int64) error
	})
	if !ok {
		t.Fatal("the MVCC service does not compact a prefix")
	}
	if err := compactor.CompactPrefix(ctx, ns, revs[1]); err != nil {
		t.Fatalf("CompactPrefix: %v", err)
	}
	if _, err := src.mvcc.GetAtRevision(ctx, key, revs[0]); !compacted(err) {
		t.Fatalf("the source's read below its compaction floor = %v, want a compacted-revision error", err)
	}

	units := NewStandaloneUnits([]string{"db1"})
	units.AttachSystem(src.store, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := units.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dst := newLeasedNode(t)
	dstUnits := NewStandaloneUnits([]string{"db1"})
	dstUnits.AttachSystem(dst.store, dst.host)
	if err := dstUnits.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	if _, err := dst.mvcc.GetAtRevision(ctx, key, revs[0]); !compacted(err) {
		t.Fatalf("the target's read below the restored floor at %d = %v, want a compacted-revision error", revs[0], err)
	}
	kv, err := dst.mvcc.GetAtRevision(ctx, key, revs[2])
	if err != nil || string(kv.Value) != "v3" {
		t.Fatalf("read above the floor at %d = %v, %v; want v3", revs[2], kv, err)
	}
}

// compacted reports whether err refuses a read below a compaction floor.
func compacted(err error) bool {
	var se *service.RevisionCompactedError
	var me *mvcc.RevisionCompactedError
	return errors.As(err, &se) || errors.As(err, &me)
}

// A database's guarded writes compare its drop-fence marker against the
// incarnation its catalog record names. A database selection carries the
// marker with the database, so the restored database takes a guarded
// write through an engine reopened over the restored store.
func TestStandaloneUnits_DatabaseSelectionCarriesTheFenceMarker(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	kv := kvOver(t, srcStore)
	marker := service.DropFenceKey(tenantid.System, "db1")
	db1 := string(SystemDatabasePrefix("db1")[0])
	if err := kv.Put(ctx, marker, []byte("inc-1")); err != nil {
		t.Fatalf("mark db1 live: %v", err)
	}
	if err := kv.Put(ctx, db1+"a", []byte("a1")); err != nil {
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
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, nopFencer{})
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	restored := kvOver(t, dstStore)
	if got, err := restored.Get(ctx, marker); err != nil || string(got) != "inc-1" {
		t.Fatalf("restored fence marker = %q, %v; want inc-1", got, err)
	}
	guard, err := service.DropFenceGuard(tenantid.System, "db1", "inc-1")
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	if err := restored.Put(service.WithWriteGuard(ctx, guard), db1+"b", []byte("b1")); err != nil {
		t.Fatalf("guarded write to the restored database: %v", err)
	}
}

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

// leaseOfKey returns the lease leases holds that binds key, or nil.
func leaseOfKey(ctx context.Context, t *testing.T, leases service.LeaseServicer, key string) *lease.Lease {
	t.Helper()
	ls, err := leases.Leases(ctx)
	if err != nil {
		t.Fatalf("Leases: %v", err)
	}
	for _, l := range ls {
		if slices.ContainsFunc(l.Keys, func(k []byte) bool { return string(k) == key }) {
			return l
		}
	}
	return nil
}

// checkRestoredOwner checks a database selection's restore kept its lease's
// ownership record: the restored database (restored) owns a lease of its
// restored key a, the target's own lease of another database (theirs, key
// b, id held) stays that database's, and revoking the restored lease
// through its database deletes a and leaves b and the target's lease.
func checkRestoredOwner(ctx context.Context, t *testing.T, kv service.MVCCKVServicer, restored, theirs *namespacedLeaseService, a, b string, held int64) {
	t.Helper()
	// A namespaced service reports its keys without its namespace.
	inA, inB := strings.TrimPrefix(a, restored.prefix), strings.TrimPrefix(b, theirs.prefix)
	got := leaseOfKey(ctx, t, restored, inA)
	if got == nil {
		t.Fatal("after the restore the database owns no lease of its restored key: the lease lost its ownership record")
	}
	if got.ID == held {
		t.Fatalf("the restored lease took the target's lease id %d", held)
	}
	if mine := leaseOfKey(ctx, t, theirs, inB); mine == nil || mine.ID != held {
		t.Fatalf("the target's own lease of its database = %+v, want lease %d", mine, held)
	}
	if err := restored.Revoke(ctx, got.ID); err != nil {
		t.Fatalf("Revoke through the restored database: %v", err)
	}
	if _, err := kv.GetRevision(ctx, a); err == nil {
		t.Fatal("the database revoked its restored lease and the key it holds is still there")
	}
	if _, err := kv.GetRevision(ctx, b); err != nil {
		t.Fatalf("the target's own leased key after the revoke: %v", err)
	}
	if mine := leaseOfKey(ctx, t, theirs, inB); mine == nil || mine.ID != held {
		t.Fatalf("after the revoke the target's own lease = %+v, want lease %d", mine, held)
	}
}

// TestStandaloneUnits_DatabaseSelectionKeepsLeaseOwners: a store-level
// database selection (the system store under its engine) captures the
// ownership records of the database's leases and restores them under the
// ids their leases take on the target, so the restored lease still belongs
// to its database; the target's own lease of the same id, owned by another
// database, is untouched (#1777).
func TestStandaloneUnits_DatabaseSelectionKeepsLeaseOwners(t *testing.T) {
	ctx := context.Background()
	db1 := tenant.ComposeNamespace(tenantid.System, "db1")
	db2 := tenant.ComposeNamespace(tenantid.System, "db2")

	src := newLeasedNode(t)
	srcDB1 := newNamespacedLeaseService(src.leases, src.mvcc, db1)
	l, err := srcDB1.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.mvcc.PutWithLease(ctx, db1+"a", []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	units := NewStandaloneUnits([]string{"db1", "db2"})
	units.AttachSystem(src.store, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := units.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dst := newLeasedNode(t)
	dstDB2 := newNamespacedLeaseService(dst.leases, dst.mvcc, db2)
	held, err := dstDB2.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if held.ID != l.ID {
		t.Fatalf("target lease id %d, want %d (the test needs colliding ids)", held.ID, l.ID)
	}
	if _, err := dst.mvcc.PutWithLease(ctx, db2+"b", []byte("t"), held.ID); err != nil {
		t.Fatalf("PutWithLease on the target: %v", err)
	}
	dstUnits := NewStandaloneUnits([]string{"db1", "db2"})
	dstUnits.AttachSystem(dst.store, dst.host)
	if err := dstUnits.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	dstDB1 := newNamespacedLeaseService(dst.leases, dst.mvcc, db1)
	checkRestoredOwner(ctx, t, dst.mvcc, dstDB1, dstDB2, db1+"a", db2+"b", held.ID)
}

// TestTenantShardUnit_DatabaseSelectionKeepsLeaseOwners is the raft twin:
// an isolated tenant's databases on its own Raft host. A database
// selection of its shard carries the ownership records of the database's
// leases, and the import renames them with the leases it renumbers (#1777).
func TestTenantShardUnit_DatabaseSelectionKeepsLeaseOwners(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	registerVolumeTenant(t, reg, "fresh")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	const sel, other = "sel/", "other/"

	src, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	srcSel := newNamespacedLeaseService(src.Lease, src.MVCC, sel)
	l, err := srcSel.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.MVCC.PutWithLease(ctx, sel+"a", []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	unit := NewTenantShardUnit(hostReg, "acme")
	// A database selection of a shard that renames ownership records
	// reads them beside the database's keys (service shardPrefixes).
	var shard service.StandaloneShardUnit = unit
	if lo, ok := shard.(service.StandaloneShardLeaseOwners); !ok || !lo.RenamesLeaseOwners() {
		t.Fatal("the tenant shard does not declare it renames lease ownership records")
	}
	prefixes := [][]byte{[]byte(sel), []byte(service.LeaseOwnerKeyPrefix + sel)}
	kvs, err := unit.ReadPrefixes(ctx, prefixes)
	if err != nil {
		t.Fatalf("ReadPrefixes: %v", err)
	}

	dst, err := hostReg.Services(ctx, "fresh")
	if err != nil {
		t.Fatalf("Services fresh: %v", err)
	}
	dstOther := newNamespacedLeaseService(dst.Lease, dst.MVCC, other)
	held, err := dstOther.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if _, err := dst.MVCC.PutWithLease(ctx, other+"b", []byte("t"), held.ID); err != nil {
		t.Fatalf("PutWithLease on the target: %v", err)
	}
	if err := NewTenantShardUnit(hostReg, "fresh").WriteKeys(ctx, kvs); err != nil {
		t.Fatalf("WriteKeys: %v", err)
	}
	dstSel := newNamespacedLeaseService(dst.Lease, dst.MVCC, sel)
	checkRestoredOwner(ctx, t, dst.MVCC, dstSel, dstOther, sel+"a", other+"b", held.ID)
}

// A tenant's lease-ownership records sit outside its namespaces but are
// its own: its unit carries them, and the system unit leaves them out, so
// a full restore's system phase never brings back a record the tenant
// phase then finds occupying the tenant's target.
func TestStandaloneUnits_SystemUnitLeavesOutTenantLeaseOwners(t *testing.T) {
	ctx := context.Background()
	src, srcStore, srcReg := barrierTenantNode(t)
	createAutoUnsealBarrierTenant(t, src, srcReg, "acme")
	owner := []byte(leaseOwnerKeyPrefix + "acme/7")
	if err := srcStore.Set(mvcc.EncodeDataKey(owner, 1), mvcc.EncodeValue([]byte("7"))); err != nil {
		t.Fatalf("Set lease owner: %v", err)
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
	if bytes.Contains(system.Data, owner) {
		t.Fatal("the system unit carries the tenant's lease-owner record")
	}

	dst, _, _ := barrierTenantNode(t)
	if err := dst.Provider("").RestoreUnit(ctx, system.Unit, system.Data); err != nil {
		t.Fatalf("RestoreUnit system: %v", err)
	}
	if err := dst.Provider("").RestoreUnit(ctx, acme.Unit, acme.Data); err != nil {
		t.Fatalf("RestoreUnit acme after the system unit: %v", err)
	}
}
