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

package lifecycle

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// An idle home -- no caller holds a lease on it -- whose lease sweeper is
// stuck in a revoke does not hold its seal past the drain deadline: the
// close cancels the expiry and returns ErrLocalHomeDrainTimeout, and the
// engine and store are closed only once the sweeper exits (#2615 review 9).
func TestLocalHome_IdleHomeStuckSweeperBoundedByDeadline(t *testing.T) {
	stuck := make(chan struct{})
	var cancelled, joined atomic.Bool
	h := &LocalTenantHome{
		tenantID:  "acme",
		stopExp:   func() { <-stuck; joined.Store(true) },
		cancelExp: func() { cancelled.Store(true) },
		released:  make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() {
		_, err := h.close(time.After(50 * time.Millisecond))
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrLocalHomeDrainTimeout) {
			t.Fatalf("close of an idle home with a stuck sweeper = %v; want ErrLocalHomeDrainTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close of an idle home waited past its deadline for the stuck sweeper")
	}
	if !cancelled.Load() {
		t.Fatal("the deadline did not cancel the lease expiry")
	}
	select {
	case <-h.released:
		t.Fatal("the home's store was closed while its sweeper was still revoking")
	case <-time.After(50 * time.Millisecond):
	}
	close(stuck)
	select {
	case <-h.released:
	case <-time.After(10 * time.Second):
		t.Fatal("the home was not released once its sweeper exited")
	}
	if !joined.Load() {
		t.Fatal("release did not join the sweeper")
	}
}
