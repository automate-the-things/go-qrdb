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
// machine replaced its store by a snapshot, which raises no watch event for
// any record it changed. Every state machine that keeps key-value records
// announces through it, whichever package it is in.
package snapshotinstall

import "sync"

// subs are the functions OnDone registered, keyed by a registration of their
// own so each unregisters exactly itself.
var (
	mu   sync.Mutex
	subs = map[*func()]struct{}{}
)

// OnDone registers fn to run after every Done and returns a function that
// unregisters it. fn runs on the goroutine that installed the snapshot and
// must not block.
func OnDone(fn func()) (stop func()) {
	ref := &fn
	mu.Lock()
	subs[ref] = struct{}{}
	mu.Unlock()
	return func() {
		mu.Lock()
		delete(subs, ref)
		mu.Unlock()
	}
}

// Done runs every registered function. A state machine calls it once a
// snapshot is installed, holding none of its locks.
func Done() {
	mu.Lock()
	fns := make([]func(), 0, len(subs))
	for ref := range subs {
		fns = append(fns, *ref)
	}
	mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}
