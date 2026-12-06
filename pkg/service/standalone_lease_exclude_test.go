package service

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
)

// TestStandaloneSelection_SystemEnvelopeLeavesOtherUnitsLeaseBindings: the
// system unit's whole-store dump (StoreKey mvcc.StoredSelectionKey, the
// lease table on) leaves out the lease binding of a key another unit
// carries -- a strict barrier tenant's key name would otherwise sit under
// the system envelope -- and keeps the binding of its own key and the
// lease table's other records.
func TestStandaloneSelection_SystemEnvelopeLeavesOtherUnitsLeaseBindings(t *testing.T) {
	tenantKey := []byte("t/strict-a/default/secret-name")
	ownKey := []byte("t/__sys/default/k")
	src := StandaloneUnitSource{
		Unit: BackupUnit{Kind: BackupUnitSystem},
		// mvcc.StoredSelectionKey returns a lease-table key as stored (this
		// package cannot import mvcc).
		StoreKey:   func(stored []byte) ([]byte, bool) { return stored, true },
		Exclude:    [][]byte{[]byte("t/strict-a/")},
		LeaseTable: true,
	}
	_, keep := storeSelection(src)

	binding := func(k []byte) []byte { return append([]byte(lease.TablePrefix+"b/"), k...) }
	if keep(binding(tenantKey)) {
		t.Fatal("the system unit kept the lease binding of a key the strict tenant's unit carries")
	}
	if !keep(binding(ownKey)) {
		t.Fatal("the system unit dropped the lease binding of its own key")
	}
	if !keep([]byte(lease.TablePrefix + "l/\x00\x00\x00\x00\x00\x00\x00\x01")) {
		t.Fatal("the system unit dropped a lease record")
	}
	if bound, ok := lease.BoundKey(binding(tenantKey)); !ok || string(bound) != string(tenantKey) {
		t.Fatalf("BoundKey = %q, %v; want the bound key", bound, ok)
	}
	if _, ok := lease.BoundKey(ownKey); ok {
		t.Fatal("BoundKey took a key outside the lease table for a binding")
	}
}
