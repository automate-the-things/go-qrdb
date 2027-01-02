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

package seal

import (
	"context"
	"sync"
	"time"
)

// epochReadWait bounds how long a retirement waits for the reads that were
// running when its scan ended. After it the epochs stay.
const epochReadWait = 10 * time.Second

// epochRetirement orders RetireUnreferencedEpochs against everything it must
// not overtake. The zero value is ready to use.
//
//   - One retirement runs at a time, from the choice of its candidates through
//     its purge (begin). Probing an epoch's pins relies on every other old
//     epoch staying pinned, which a second retirement would break.
//   - A read announces itself before it fetches ciphertext and ends once it
//     has decrypted it (reads). It never waits. A retirement scans first and
//     then waits for the reads announced before the scan ended: they may hold
//     ciphertext the scan no longer found. A later read cannot, because
//     nothing new is sealed under an old epoch.
//   - ReopenKeyed takes a hold before it reads the root-key blob (reopening).
//     The commit of a retirement, which gives back the pins and purges, runs
//     under commit and does nothing while a hold is out. So a reopen comes
//     either before the commit, and stops it, or after it, and reads the
//     shortened blob.
//
// Lock order: the retirement's turn, then rootKeyRewrap (given back before the
// scan), or the turn, then commit, then the EpochBarrier's lock, whose state
// persister only tries rootKeyRewrap. No lock but the turn is held during a
// scan or the wait for reads, and only a retirement takes the turn, so a
// source may read through the barrier. Nothing takes commit while it holds
// rootKeyRewrap or the EpochBarrier's lock.
type epochRetirement struct {
	turnOnce sync.Once
	turn     chan struct{}

	reads epochReads

	commit  sync.Mutex
	reopens int // guarded by commit

	// readWait replaces epochReadWait when set. A test seam only: zero in
	// production.
	readWait time.Duration
}

// begin waits for a retirement already running, and returns the func that
// ends this one.
func (r *epochRetirement) begin(ctx context.Context) (func(), error) {
	r.turnOnce.Do(func() { r.turn = make(chan struct{}, 1) })
	select {
	case r.turn <- struct{}{}:
		return func() { <-r.turn }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// reopening holds every retirement off, and returns the func that gives the
// hold back when the reopen fails.
func (r *epochRetirement) reopening() func() {
	r.commit.Lock()
	defer r.commit.Unlock()
	r.reopens++
	return func() {
		r.commit.Lock()
		defer r.commit.Unlock()
		r.reopens--
	}
}

// reopened reports whether a hold is out.
func (r *epochRetirement) reopened() bool {
	r.commit.Lock()
	defer r.commit.Unlock()
	return r.reopens > 0
}

// waitForReads waits until every read begun before the call has ended, and
// reports whether they did before the wait ran out.
func (r *epochRetirement) waitForReads(ctx context.Context) (bool, error) {
	wait := r.readWait
	if wait == 0 {
		wait = epochReadWait
	}
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if r.reads.drain(waitCtx) {
		return true, nil
	}
	return false, ctx.Err()
}

// epochReads tracks the reads that may hold ciphertext they have fetched and
// not yet decrypted. Each belongs to the turn it began in.
type epochReads struct {
	mu     sync.Mutex
	turn   uint64
	active map[uint64]int
	// ended, when a drain waits, is closed as the last read of a turn ends.
	ended chan struct{}
}

// begin announces a read, before it fetches any ciphertext, and returns the
// turn to pass to end.
func (r *epochReads) begin() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active == nil {
		r.active = make(map[uint64]int)
	}
	r.active[r.turn]++
	return r.turn
}

// end ends a read of the given turn.
func (r *epochReads) end(turn uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active[turn]--; r.active[turn] > 0 {
		return
	}
	delete(r.active, turn)
	if r.ended != nil {
		close(r.ended)
		r.ended = nil
	}
}

// drain starts a new turn and waits until every read of an earlier one has
// ended. It reports false when ctx ends first.
func (r *epochReads) drain(ctx context.Context) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.turn++
	for before := r.turn; r.activeBefore(before); {
		if r.ended == nil {
			r.ended = make(chan struct{})
		}
		if !r.waitUnlocked(ctx, r.ended) {
			return false
		}
	}
	return true
}

// waitUnlocked gives mu up while it waits for ended.
func (r *epochReads) waitUnlocked(ctx context.Context, ended <-chan struct{}) bool {
	r.mu.Unlock()
	defer r.mu.Lock()
	select {
	case <-ended:
		return true
	case <-ctx.Done():
		return false
	}
}

func (r *epochReads) activeBefore(turn uint64) bool {
	for t := range r.active {
		if t < turn {
			return true
		}
	}
	return false
}
