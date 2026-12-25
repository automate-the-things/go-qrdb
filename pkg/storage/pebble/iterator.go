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
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// pebbleIterator implements storage.Iterator backed by a PebbleDB iterator.
// Key() and Value() return defensive copies since PebbleDB invalidates the
// underlying byte slices on the next iterator movement.
type pebbleIterator struct {
	iter   *pebble.Iterator
	closed atomic.Bool
	err    error
	// store is the store (or the admitted view of it) the iterator was
	// opened on, nil when it has no seal check. An
	// iterator opened before the barrier seals is invalid from the seal on,
	// and sealed keeps the *SealedError it met for Error.
	store  *PebbleStorage
	sealed error
	// released records that the store's Close closed iter before it closed
	// the database (PebbleStorage.releaseIterators). Close writes it under
	// the store's gate held exclusive; every method reads it under the gate
	// held shared, so no method touches iter once the store has released it.
	released bool
}

// enter holds the store's close gate shared for one method call, so the
// store's Close cannot release iter or the database under the call. It
// reports false, with the gate not held, once the store has closed: its
// Close released a tracked iterator, and an untracked one (a batch's) must
// not touch the closed database either. An iterator with no store has no
// gate to hold.
func (it *pebbleIterator) enter() bool {
	if it.store == nil {
		return true
	}
	it.store.gate.RLock()
	if it.released || it.store.closed.Load() {
		it.store.gate.RUnlock()
		return false
	}
	return true
}

// leave releases the gate enter held.
func (it *pebbleIterator) leave() {
	if it.store != nil {
		it.store.gate.RUnlock()
	}
}

// step runs one positioning call on iter inside the store's close gate.
func (it *pebbleIterator) step(move func(*pebble.Iterator) bool) bool {
	if !it.enter() {
		return false
	}
	defer it.leave()
	if !it.usable() {
		return false
	}
	return it.moved(move(it.iter))
}

// usable reports whether the iterator may touch its Pebble iterator: it is
// open, has no error, and its store's barrier admits reads. A refusal by the
// barrier is kept, so the iterator stays invalid after an unseal.
func (it *pebbleIterator) usable() bool {
	if it.iter == nil || it.closed.Load() || it.err != nil || it.sealed != nil {
		return false
	}
	if err := it.readable(); err != nil {
		it.sealed = err
		return false
	}
	return true
}

// buildIterOptions translates storage.IteratorOptions to pebble.IterOptions.
// readable is the seal check of the store the iterator was opened on; an
// iterator with no store admits every read.
func (it *pebbleIterator) readable() error {
	if it.store == nil {
		return nil
	}
	return it.store.readable()
}

// sealedAfterCopy rechecks the seal after a key or value has been copied out
// of the iterator: a copy that straddles the seal is wiped and the sealed
// error returned, so the caller serves nothing read across it.
func (it *pebbleIterator) sealedAfterCopy(vals ...[]byte) error {
	if it.store == nil {
		return nil
	}
	return it.store.sealedAfterRead(vals...)
}

// moved settles a move: a move that lands on an entry, or finds none, while
// the barrier seals reports the seal instead, so whether the move found an
// entry (and so whether a key lies in a range) is not revealed across the
// seal.
func (it *pebbleIterator) moved(ok bool) bool {
	if !ok {
		// A positioning call that failed on a read leaves the cause in the
		// Pebble iterator's error; end-of-iteration leaves it nil. Record it
		// now, so Error reports it ahead of a seal or a store Close that
		// comes later -- either would otherwise be the answer, and the read
		// error that actually stopped the iterator would be lost.
		if err := it.iter.Error(); err != nil {
			it.recordErr(err)
			return false
		}
		// A move that found no entry while the barrier sealed reports the
		// seal too: were only a found entry refused, a clean end would
		// tell the caller across the seal that the range holds no key.
		if err := it.sealedAfterCopy(); err != nil {
			it.sealed = err
		}
		return false
	}
	if err := it.sealedAfterCopy(); err != nil {
		it.sealed = err
		return false
	}
	return true
}

func buildIterOptions(opts *storage.IteratorOptions) *pebble.IterOptions {
	iterOpts := &pebble.IterOptions{}
	if opts == nil {
		return iterOpts
	}

	if opts.LowerBound != nil {
		iterOpts.LowerBound = opts.LowerBound
	}
	if opts.UpperBound != nil {
		iterOpts.UpperBound = opts.UpperBound
	}
	if opts.OnlyKeys {
		iterOpts.KeyTypes = pebble.IterKeyTypePointsOnly
	}
	return iterOpts
}

// newIterator creates a new iterator over the database.
// Returns a sentinel (nil inner iterator) on error; the error is surfaced
// via the Error() method.
func newIterator(db *pebble.DB, opts *storage.IteratorOptions, store *PebbleStorage) storage.Iterator {
	iterOpts := buildIterOptions(opts)
	iter, err := db.NewIter(iterOpts)
	if err != nil {
		return &pebbleIterator{err: err}
	}
	return store.track(&pebbleIterator{iter: iter, store: store})
}

// newSnapshotIterator creates a new iterator over a snapshot.
func newSnapshotIterator(snap *pebble.Snapshot, opts *storage.IteratorOptions, store *PebbleStorage) storage.Iterator {
	iterOpts := buildIterOptions(opts)
	iter, err := snap.NewIter(iterOpts)
	if err != nil {
		return &pebbleIterator{err: err}
	}
	return store.track(&pebbleIterator{iter: iter, store: store})
}

// SeekToFirst positions the iterator at the first key.
func (it *pebbleIterator) SeekToFirst() bool {
	return it.step((*pebble.Iterator).First)
}

// SeekToLast positions the iterator at the last key.
func (it *pebbleIterator) SeekToLast() bool {
	return it.step((*pebble.Iterator).Last)
}

// Seek positions the iterator at the first key >= target.
func (it *pebbleIterator) Seek(target []byte) bool {
	return it.step(func(i *pebble.Iterator) bool { return i.SeekGE(target) })
}

// Next advances the iterator to the next key.
func (it *pebbleIterator) Next() bool {
	return it.step((*pebble.Iterator).Next)
}

// Prev moves the iterator to the previous key.
func (it *pebbleIterator) Prev() bool {
	return it.step((*pebble.Iterator).Prev)
}

// Valid reports whether the iterator is positioned at a valid entry. It
// reports false once an error has been recorded, so a loop over the
// iterator ends and the caller's Error check reports the failure.
func (it *pebbleIterator) Valid() bool {
	if !it.enter() {
		return false
	}
	defer it.leave()
	return it.valid()
}

// valid is Valid with the store's close gate already held.
func (it *pebbleIterator) valid() bool {
	if !it.usable() {
		return false
	}
	return it.iter.Valid()
}

// Key returns a copy of the current key. Returns nil when the iterator
// is not positioned at a valid entry.
func (it *pebbleIterator) Key() []byte {
	if !it.enter() {
		return nil
	}
	defer it.leave()
	if !it.valid() {
		return nil
	}
	k := it.iter.Key()
	out := make([]byte, len(k))
	copy(out, k)
	// A key read across the seal is wiped, not served.
	if err := it.sealedAfterCopy(out); err != nil {
		it.sealed = err
		return nil
	}
	return out
}

// Value returns a copy of the current value. Returns nil when the iterator
// is not positioned at a valid entry, or when fetching the value fails: a
// value stored out of line is read lazily, and pebble.Iterator.Value panics
// when that read fails (an I/O error or a corrupt value block). Value reads
// with ValueAndErr instead and records the first such failure, after which
// Valid reports false and Error returns it.
func (it *pebbleIterator) Value() []byte {
	if !it.enter() {
		return nil
	}
	defer it.leave()
	if !it.valid() {
		return nil
	}
	v, err := it.iter.ValueAndErr()
	if err != nil {
		it.recordErr(err)
		return nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	// A value read across the seal is wiped, not served.
	if err := it.sealedAfterCopy(out); err != nil {
		it.sealed = err
		return nil
	}
	return out
}

// recordErr keeps err as the iterator's error unless one is already recorded:
// Error reports the first failure, not the last.
func (it *pebbleIterator) recordErr(err error) {
	if it.err == nil {
		it.err = err
	}
}

// Error returns any accumulated error encountered during iteration, or the
// error that prevented iterator creation. It reports the first error
// recorded: neither a store Close that releases the iterator afterwards
// (*storage.ClosedError) nor a barrier that seals afterwards (*SealedError)
// masks it. An iterator records at most one of a read error and a seal, since
// either makes it unusable, so whichever it holds is the first; only an
// iterator holding neither asks the barrier again.
func (it *pebbleIterator) Error() error {
	// it.err is read only after enter: the store's Close records the Pebble
	// iterator's error into it under the gate's write lock, so a read before
	// the gate races that write. enter's read lock orders this read after a
	// Close it observed, in both branches.
	if !it.enter() {
		// The store's Close released the iterator under it. A read error
		// recorded first -- by this iterator or by the release -- is the
		// answer, ahead of the seal and the closed store.
		if it.err != nil {
			return &storage.IteratorError{Err: it.err}
		}
		if it.sealed != nil {
			return it.sealed
		}
		return &storage.ClosedError{}
	}
	defer it.leave()
	if it.err != nil {
		return &storage.IteratorError{Err: it.err}
	}
	if it.sealed == nil && it.iter != nil && !it.closed.Load() {
		if err := it.readable(); err != nil {
			it.sealed = err
		}
	}
	if it.sealed != nil {
		return it.sealed
	}
	if it.iter == nil {
		return nil
	}
	if err := it.iter.Error(); err != nil {
		return &storage.IteratorError{Err: err}
	}
	return nil
}

// Close releases resources held by the iterator. Calling Close on an
// already-closed iterator is a no-op.
func (it *pebbleIterator) Close() error {
	if !it.closed.CompareAndSwap(false, true) {
		return nil
	}
	if it.iter == nil {
		return nil
	}
	// A store whose Close has already released the iterator leaves
	// nothing to close.
	if !it.enter() {
		return nil
	}
	defer it.leave()
	it.store.forget(it)
	if err := it.iter.Close(); err != nil {
		return &storage.IteratorError{Err: err}
	}
	return nil
}
