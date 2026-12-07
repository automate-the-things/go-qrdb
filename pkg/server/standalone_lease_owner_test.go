package server

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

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
