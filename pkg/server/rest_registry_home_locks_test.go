package server

import (
	"strings"
	"testing"
	"time"
)

// TestLockService_TenantLocksInHome: a barrier tenant's locks, leases and
// sequences, taken through the registry every transport resolves them by,
// live in the tenant's own home store, in both modes. The system shard holds
// none of them, and no tenant's home holds another tenant's.
func TestLockService_TenantLocksInHome(t *testing.T) {
	ids := []string{"acme", "beta"}
	forEachHomeMode(t, func(t *testing.T, n *homeDataNode) {
		for _, id := range ids {
			ctx := tenantCtx(id)
			for _, db := range []string{"default", "sql"} {
				name := "lk-" + id + "-" + db
				locks, err := n.r.LockService(id, db)
				if err != nil {
					t.Fatalf("LockService(%s, %s): %v", id, db, err)
				}
				l, err := locks.TryLock(ctx, name, "holder-"+id, time.Minute, false)
				if err != nil {
					t.Fatalf("TryLock(%s, %s): %v", id, db, err)
				}
				// A second resolution sees the same lock: it is held in
				// the tenant's store, not in the servicer that took it.
				again, err := n.r.LockService(id, db)
				if err != nil {
					t.Fatalf("LockService(%s, %s) again: %v", id, db, err)
				}
				st, err := again.Status(ctx, name)
				if err != nil || st == nil || st.FencingToken != l.FencingToken {
					t.Fatalf("Status(%s, %s) = %+v, %v; want token %d", id, db, st, err, l.FencingToken)
				}

				leases, err := n.r.LeaseService(id, db)
				if err != nil {
					t.Fatalf("LeaseService(%s, %s): %v", id, db, err)
				}
				granted, err := leases.Grant(ctx, 60)
				if err != nil {
					t.Fatalf("Grant(%s, %s): %v", id, db, err)
				}
				if _, err := n.home(t, id).Lease.TimeToLive(ctx, granted.ID); err != nil {
					t.Fatalf("lease %d of %s at %s not in its home: %v", granted.ID, id, db, err)
				}

				seqs, err := n.r.SequenceService(id, db)
				if err != nil {
					t.Fatalf("SequenceService(%s, %s): %v", id, db, err)
				}
				if _, _, err := seqs.Allocate(ctx, db, "seq-"+id, 3); err != nil {
					t.Fatalf("Allocate(%s, %s): %v", id, db, err)
				}
				if v, err := seqs.Peek(ctx, db, "seq-"+id); err != nil || v != 3 {
					t.Fatalf("Peek(%s, %s) = %d, %v; want 3", id, db, v, err)
				}
			}
		}

		for _, id := range ids {
			keys := listKeys(t, n.home(t, id).KV)
			for _, want := range []string{"lk-" + id + "-default", "lk-" + id + "-sql", "seq-" + id} {
				if !containsKeyWith(keys, want) {
					t.Errorf("home of %s holds no key naming %q; keys = %q", id, want, keys)
				}
			}
			for _, other := range ids {
				if other != id && (containsKeyWith(keys, "lk-"+other+"-") || containsKeyWith(keys, "seq-"+other)) {
					t.Errorf("home of %s holds a lock or sequence of %s: %q", id, other, keys)
				}
			}
		}
		requireNoTenantResidue(t, n, ids...)
		if keys := listKeys(t, n.system); len(keys) != 0 {
			t.Errorf("system shard keys after tenant locks, leases and sequences = %q, want none", keys)
		}
	}, ids...)
}

func containsKeyWith(keys []string, part string) bool {
	for _, k := range keys {
		if strings.Contains(k, part) {
			return true
		}
	}
	return false
}
