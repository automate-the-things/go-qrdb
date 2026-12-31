// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package lease

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A keep-alive that runs beside an online restore (Reload) of the lease
// table is never lost: it lands either before Reload copies the deadline or
// on the replacement lease after it.
func TestReload_ConcurrentRenewalIsNotLost(t *testing.T) {
	st := memory.NewStorage()
	clk := newFakeClock()
	var leading atomic.Bool
	leading.Store(true)
	lr := leaderLessor(t, clk, &leading)
	l, err := lr.Grant(st, 10)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 300 {
		clk.Advance(8 * time.Second)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := lr.Reload(st); err != nil {
				t.Errorf("Reload: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := lr.RenewLocal(l.ID); err != nil {
				t.Errorf("RenewLocal: %v", err)
			}
		}()
		wg.Wait()
		if got := lr.Lookup(l.ID).RemainingTTL; got != 10 {
			t.Fatalf("round %d: remaining after a renewal beside Reload = %d, want 10", i, got)
		}
	}
}
