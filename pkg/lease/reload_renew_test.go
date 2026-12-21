// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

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
