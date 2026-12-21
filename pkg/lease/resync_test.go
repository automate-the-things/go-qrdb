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
