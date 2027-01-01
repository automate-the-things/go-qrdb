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

// Package snapshotinstall tells the watchers of this process that a state
package snapshotinstall

import (
	"sync"
	"testing"
)

// TestDone_RunsWhatIsRegistered proves every registered function runs once per
// Done, and that stop ends its own registration only, also when the same
// function is registered twice.
func TestDone_RunsWhatIsRegistered(t *testing.T) {
	var first, second int
	countFirst := func() { first++ }
	stopFirst := OnDone(countFirst)
	stopAgain := OnDone(countFirst)
	stopSecond := OnDone(func() { second++ })
	defer stopSecond()

	Done()
	if first != 2 || second != 1 {
		t.Fatalf("after Done: first ran %d times, second %d; want 2 and 1", first, second)
	}

	stopFirst()
	stopFirst() // a second stop is harmless
	Done()
	if first != 3 || second != 2 {
		t.Fatalf("after one stop: first ran %d times, second %d; want 3 and 2", first, second)
	}

	stopAgain()
	Done()
	if first != 3 || second != 3 {
		t.Fatalf("after both stops: first ran %d times, second %d; want 3 and 3", first, second)
	}
}

// TestDone_FunctionMayUnregisterItself proves Done holds no lock while the
// functions run: one that unregisters itself does not block.
func TestDone_FunctionMayUnregisterItself(t *testing.T) {
	var ran int
	var stop func()
	stop = OnDone(func() { ran++; stop() })
	Done()
	Done()
	if ran != 1 {
		t.Fatalf("ran %d times, want 1", ran)
	}
}

// TestDone_Concurrent registers, announces and unregisters from several
// goroutines, for the race detector.
func TestDone_Concurrent(t *testing.T) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			ran := make(chan struct{}, 64)
			stop := OnDone(func() {
				select {
				case ran <- struct{}{}:
				default:
				}
			})
			Done()
			<-ran
			stop()
		})
	}
	wg.Wait()
}
