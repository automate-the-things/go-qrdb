// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pebble

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// pebbleSnapshot implements storage.Snapshot backed by a PebbleDB snapshot.
//
// store is the snapshot's parent. Closing the store closes the DB the snapshot
// reads through — PebbleDB reports the open snapshot as leaked but closes
// anyway — so the snapshot's own closed flag is not enough and every read
// re-enters the store's close gate. See PebbleStorage for why the gate exists.
type pebbleSnapshot struct {
	store  *PebbleStorage
	snap   *pebble.Snapshot
	closed atomic.Bool
	// parent is the snapshot an admitted view (Admitted) shares its Pebble
	// snapshot with; nil for a snapshot that owns snap.
	parent *pebbleSnapshot
	// life is the Pebble snapshot's lifetime, shared by the owner and every
	// view of it: a read holds it shared from its closed check through its
	// use of snap, and the owner's Close holds it exclusively, so the owner
	// never closes snap under a view's Get or NewIterator.
	life *snapLife
}

// snapLife serializes the close of a Pebble snapshot against the reads of
// every view that shares it.
type snapLife struct {
	mu     sync.RWMutex
	closed bool
}

// Admitted returns a view of s for the operation a admitted: it reads the
// same Pebble snapshot (the same point-in-time contents), but through
// s's store admitted by a (PebbleStorage.Admitted), so its reads, and the
// reads of its iterators, are served after the seal's gate closes while a
// holds the drain open, and refused once the barrier seals. An admission
// another store's watch issued admits nothing. The view does not own the
// Pebble snapshot: its Close only closes the view, and its reads are
// refused once s is closed. A nil a returns a view with s's public reads.
func (s *pebbleSnapshot) Admitted(a *Admission) storage.Snapshot {
	return &pebbleSnapshot{store: s.store.Admitted(a), snap: s.snap, parent: s, life: s.life}
}

// isClosed reports whether the snapshot, or the snapshot an admitted view
// shares its Pebble snapshot with, is closed.
func (s *pebbleSnapshot) isClosed() bool {
	// Walk the whole chain: a view of a view shares the owner's Pebble
	// snapshot, so closing the owner or any view between refuses it too.
	// The caller holds s.life.mu, so the owner's close is seen here.
	return s.closed.Load() || s.life.closed || (s.parent != nil && s.parent.isClosed())
}

// newSnapshot wraps a PebbleDB snapshot taken from s.
func newSnapshot(s *PebbleStorage, snap *pebble.Snapshot) storage.Snapshot {
	return &pebbleSnapshot{store: s, snap: snap, life: &snapLife{}}
}

// Get retrieves the value for the given key from the snapshot. Returns a
// defensive copy. Returns nil, nil when the key does not exist.
func (s *pebbleSnapshot) Get(key []byte) ([]byte, error) {
	s.life.mu.RLock()
	defer s.life.mu.RUnlock()
	if s.isClosed() {
		return nil, &storage.SnapshotError{Op: "get", Err: &storage.ClosedError{}}
	}
	if len(key) == 0 {
		return nil, &storage.SnapshotError{Op: "get", Err: storage.ErrEmptyKey}
	}

	s.store.gate.RLock()
	defer s.store.gate.RUnlock()
	if s.store.closed.Load() {
		return nil, &storage.SnapshotError{Op: "get", Err: &storage.ClosedError{}}
	}
	// A snapshot taken before the seal serves nothing once it seals.
	if err := s.store.readable(); err != nil {
		return nil, &storage.SnapshotError{Op: "get", Err: err}
	}

	var result []byte
	value, closer, err := s.snap.Get(key)
	if err == nil {
		result = make([]byte, len(value))
		copy(result, value)
		_ = closer.Close()
	}
	// A read that straddles the seal returns neither its value nor whether
	// the key was found.
	if sealErr := s.store.sealedAfterRead(result); sealErr != nil {
		return nil, &storage.SnapshotError{Op: "get", Err: sealErr}
	}
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, &storage.SnapshotError{Op: "get", Err: err}
	}
	return result, nil
}

// NewIterator creates an iterator over the snapshot. A nil opts creates
// an unbounded forward iterator.
func (s *pebbleSnapshot) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	s.life.mu.RLock()
	defer s.life.mu.RUnlock()
	if s.isClosed() {
		return storage.NewClosedIterator()
	}

	s.store.gate.RLock()
	defer s.store.gate.RUnlock()
	if s.store.closed.Load() {
		return storage.NewClosedIterator()
	}
	if err := s.store.readable(); err != nil {
		return &pebbleIterator{sealed: err}
	}
	return newSnapshotIterator(s.snap, opts, s.store)
}


// IteratesBounded implements storage.BoundedReader: its iterators step
// through the key space lazily.
func (s *pebbleSnapshot) IteratesBounded() bool { return true }

// Close releases resources held by the snapshot. Calling Close on an
// already-closed snapshot is a no-op, and so is closing one whose store has
// already been closed: the DB that owned the snapshot is gone, so there is
// nothing left to release.
func (s *pebbleSnapshot) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if s.parent != nil {
		// An admitted view never closes the Pebble snapshot it shares.
		return nil
	}

	// No view's read is between its closed check and its use of snap.
	s.life.mu.Lock()
	defer s.life.mu.Unlock()
	s.life.closed = true

	s.store.gate.RLock()
	defer s.store.gate.RUnlock()
	if s.store.closed.Load() {
		return nil
	}
	if err := s.snap.Close(); err != nil {
		return &storage.SnapshotError{Op: "close", Err: err}
	}
	return nil
}
