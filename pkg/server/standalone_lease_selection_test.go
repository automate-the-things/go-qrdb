package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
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
