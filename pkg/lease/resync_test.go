// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lease

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestResync_KeepsUnaffectedLeasesDeadlineAndPending checks that rolling
// back a failed batch with Resync leaves a lease the batch did not touch
// as it was: its deadline is not re-measured from now and its pending
// checkpoint token is kept, while the batch's own grant is undone and the
// ID sequence goes back to what storage holds.
func TestResync_KeepsUnaffectedLeasesDeadlineAndPending(t *testing.T) {
	clk := clocktest.New()
	st := memory.NewStorage()
	lr := NewLessor(WithClock(clk))
	a, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant A: %v", err)
	}
	clk.Advance(50 * time.Second)

	lr.mu.RLock()
	la := lr.leases[a.ID]
	lr.mu.RUnlock()
	la.mu.Lock()
	la.pending = 7
	la.mu.Unlock()

	// The failed batch: a grant staged into a batch that never commits.
	if _, err := lr.Grant(nopWriter{}, 60); err != nil {
		t.Fatalf("Grant in the failed batch: %v", err)
	}

	if err := lr.Resync(st); err != nil {
		t.Fatalf("Resync: %v", err)
	}
	if n := lr.Count(); n != 1 {
		t.Fatalf("lessor after Resync holds %d leases; want 1", n)
	}
	got, err := lr.TimeToLive(a.ID)
	if err != nil {
		t.Fatalf("TimeToLive(A): %v", err)
	}
	if got.RemainingTTL > 10 {
		t.Errorf("lease A remaining TTL after Resync = %ds; want <= 10s, its deadline before the failed batch", got.RemainingTTL)
	}
	lr.mu.RLock()
	la = lr.leases[a.ID]
	seq := lr.idSeq
	lr.mu.RUnlock()
	la.mu.RLock()
	pending := la.pending
	la.mu.RUnlock()
	if pending != 7 {
		t.Errorf("lease A pending checkpoint token after Resync = %d; want 7", pending)
	}
	if seq != a.ID {
		t.Errorf("ID sequence after Resync = %d; want %d, the last committed grant", seq, a.ID)
	}
}

// TestResync_RebuildsAChangedLease checks that a lease whose in-memory
// record the failed batch changed goes back to the stored record, as
// Restore builds it.
func TestResync_RebuildsAChangedLease(t *testing.T) {
	clk := clocktest.New()
	st := memory.NewStorage()
	lr := NewLessor(WithClock(clk))
	a, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant A: %v", err)
	}
	lr.mu.RLock()
	la := lr.leases[a.ID]
	lr.mu.RUnlock()
	la.mu.Lock()
	la.checkpointTTL = 5
	la.pending = 7
	la.mu.Unlock()

	if err := lr.Resync(st); err != nil {
		t.Fatalf("Resync: %v", err)
	}
	lr.mu.RLock()
	la = lr.leases[a.ID]
	lr.mu.RUnlock()
	la.mu.RLock()
	cp, pending := la.checkpointTTL, la.pending
	la.mu.RUnlock()
	if cp != 0 || pending != 0 {
		t.Errorf("changed lease after Resync: checkpointTTL %d, pending %d; want 0, 0 (the stored record)", cp, pending)
	}
}

// resyncRemaining grants a 60s lease on storage, lets 50s pass, runs fail
// as a batch that BeginBatch marked and that never commits, resyncs from
// storage, and returns the lease's remaining TTL after the rollback.
func resyncRemaining(t *testing.T, fail func(lr *Lessor, id int64)) int64 {
	t.Helper()
	clk := clocktest.New()
	st := memory.NewStorage()
	lr := NewLessor(WithClock(clk))
	a, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant A: %v", err)
	}
	clk.Advance(50 * time.Second)
	lr.BeginBatch()
	fail(lr, a.ID)
	if err := lr.Resync(st); err != nil {
		t.Fatalf("Resync: %v", err)
	}
	got, err := lr.TimeToLive(a.ID)
	if err != nil {
		t.Fatalf("TimeToLive(A) after Resync: %v", err)
	}
	return got.RemainingTTL
}

// TestResync_FailedKeepAliveKeepsDeadline checks that a renewal applied in
// a batch that fails does not extend the lease once Resync rolls it back:
// after checkpointing began (the renewal moves the lease's renewal index,
// so its record no longer matches storage's), and when the same batch
// revoked the lease after renewing it (the lease is gone from memory).
// Either way the lease has the deadline it had before the batch, not a
// full TTL again.
func TestResync_FailedKeepAliveKeepsDeadline(t *testing.T) {
	cases := map[string]func(t *testing.T) func(lr *Lessor, id int64){
		"renewal index moved": func(t *testing.T) func(lr *Lessor, id int64) {
			return func(lr *Lessor, id int64) {
				lr.recordFrom.Store(1)
				lr.applying.Store(9)
				if _, err := lr.KeepAlive(nopWriter{}, id); err != nil {
					t.Fatalf("KeepAlive in the failed batch: %v", err)
				}
				lr.mu.RLock()
				idx := lr.leases[id].renewIndex
				lr.mu.RUnlock()
				if idx != 9 {
					t.Fatalf("renewal index after KeepAlive = %d; want 9, so the record differs from storage's", idx)
				}
			}
		},
		"renewed then revoked": func(t *testing.T) func(lr *Lessor, id int64) {
			return func(lr *Lessor, id int64) {
				if _, err := lr.KeepAlive(nopWriter{}, id); err != nil {
					t.Fatalf("KeepAlive in the failed batch: %v", err)
				}
				if _, err := lr.Revoke(nopWriter{}, id); err != nil {
					t.Fatalf("Revoke in the failed batch: %v", err)
				}
			}
		},
	}
	for name, fail := range cases {
		t.Run(name, func(t *testing.T) {
			if got := resyncRemaining(t, fail(t)); got > 10 {
				t.Errorf("remaining TTL after the failed batch's rollback = %ds; want <= 10s, the deadline before it", got)
			}
		})
	}
}

// TestKeepAlive_RecordsOnlyWhileTracking checks that KeepAlive records a
// renewal for rollback only after BeginBatch asked for it: a lessor whose
// backend never calls BeginBatch keeps no renewal bookkeeping however many
// leases it grants, renews and revokes.
func TestKeepAlive_RecordsOnlyWhileTracking(t *testing.T) {
	st := memory.NewStorage()
	lr := NewLessor(WithClock(clocktest.New()))
	for i := 0; i < 5; i++ {
		l, err := lr.Grant(st, 60)
		if err != nil {
			t.Fatalf("Grant: %v", err)
		}
		if _, err := lr.KeepAlive(st, l.ID); err != nil {
			t.Fatalf("KeepAlive: %v", err)
		}
		if _, err := lr.Revoke(st, l.ID); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
	}
	lr.renewedMu.Lock()
	n := len(lr.renewedFrom)
	lr.renewedMu.Unlock()
	if n != 0 {
		t.Fatalf("renewals recorded without BeginBatch = %d; want none", n)
	}

	lr.BeginBatch()
	l, err := lr.Grant(st, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := lr.KeepAlive(st, l.ID); err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}
	lr.renewedMu.Lock()
	_, recorded := lr.renewedFrom[l.ID]
	lr.renewedMu.Unlock()
	if !recorded {
		t.Fatal("a renewal after BeginBatch was not recorded for rollback")
	}
}
