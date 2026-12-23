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

package quiesce

import (
	"errors"
	"slices"
	"testing"
)

// TestLease_UnregisterWithWorkInFlightStaysInTheDrain: a store that closes
// while an operation it admitted is still running must not take that
// operation out of the drain: the seal waits for it, or names it.
func TestLease_UnregisterWithWorkInFlightStaysInTheDrain(t *testing.T) {
	var g Gate
	l := g.Register("db")
	if err := l.Acquire(); err != nil {
		t.Fatal(err)
	}
	l.Unregister()
	g.Close()

	var timeout *DrainTimeoutError
	if err := g.Drain(-1); !errors.As(err, &timeout) || !slices.Equal(timeout.Stores, []string{"db"}) {
		t.Fatalf("Drain with an unregistered lease in flight = %v; want a DrainTimeoutError naming db", err)
	}

	l.Release()
	if err := g.Drain(-1); err != nil {
		t.Fatalf("Drain after the last operation returned = %v; want nil", err)
	}
	g.mu.Lock()
	n := len(g.leases)
	g.mu.Unlock()
	if n != 0 {
		t.Fatalf("leases = %d after the unregistered lease's last Release; want 0", n)
	}
}

// TestLease_AcquireAfterUnregisterRefuses: a closed store admits nothing,
// even on an open gate, so no operation can start that the drain cannot see.
func TestLease_AcquireAfterUnregisterRefuses(t *testing.T) {
	var g Gate
	l := g.Register("db")
	l.Unregister()
	if err := l.Acquire(); !errors.Is(err, ErrSealing) {
		t.Fatalf("Acquire after Unregister = %v; want ErrSealing", err)
	}
	g.Close()
	if err := g.Drain(-1); err != nil {
		t.Fatalf("Drain after a refused Acquire = %v; want nil (nothing held)", err)
	}
}
