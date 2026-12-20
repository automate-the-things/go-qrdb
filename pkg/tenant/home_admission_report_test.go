package tenant

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestAdmittedHomeStore_ReportsTheBarrierStore: the admitted home store, and
// the namespaced home store over it, report what the tenant barrier's KV
// store under them reports; an entry that cannot be resolved reports none.
func TestAdmittedHomeStore_ReportsTheBarrierStore(t *testing.T) {
	f, store := admittedHomeFixture(t, &countingAdmission{})
	if !kvstore.HasGuardedBatch(store) {
		t.Fatal("home store over a batching barrier reports no guarded batch")
	}
	homes, err := NewLocalHomes(f.reg, WithHomeAdmission(&countingAdmission{}))
	if err != nil {
		t.Fatalf("NewLocalHomes: %v", err)
	}
	ghost := &admittedHomeStore{homes: homes, tenantID: "ghost"}
	if ghost.HasGuardedBatch() {
		t.Fatal("an unresolvable tenant reports a guarded batch")
	}
}
