package sqlitevfs

import (
	"bytes"
	"testing"
)

// BeginAt refuses a revision ahead of the backend's, standalone (local MVCC
// backend) and over the replicated service backend, and a refusal leaves
// the store pinning the current revision as before.
func TestStoreBeginAt_RefusesRevisionAheadOfBackend(t *testing.T) {
	sb, _ := newServiceBackend(t)
	for name, b := range map[string]Backend{"mvcc": newTestBackend(t), "service": sb} {
		t.Run(name, func(t *testing.T) {
			s := newTestStore(t, b, "app.db")
			rev := seed(t, s, 0x01)
			for _, ahead := range []int64{rev + 1, rev + 1000} {
				if txn, err := s.BeginAt(t.Context(), ahead); err == nil {
					_ = txn.Rollback(t.Context())
					t.Fatalf("BeginAt(%d) with the backend at %d succeeded", ahead, rev)
				}
			}
			txn, err := s.BeginAt(t.Context(), rev)
			if err != nil {
				t.Fatalf("BeginAt(%d): %v", rev, err)
			}
			if got := readAll(t, txn); !bytes.Equal(got, pageOf(0x01)) {
				t.Fatalf("BeginAt(%d) reads page fill %#x, want 0x01", rev, got[0])
			}
			if err := txn.Rollback(t.Context()); err != nil {
				t.Fatalf("Rollback: %v", err)
			}
		})
	}
}
