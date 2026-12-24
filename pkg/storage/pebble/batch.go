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
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// Compile-time interface assertion.
var _ storage.Batch = (*pebbleBatch)(nil)

// pebbleBatch implements storage.Batch backed by a PebbleDB batch.
// Thread-safe: all mutation methods are guarded by a mutex.
//
// store is the batch's parent. A batch's own closed flag says nothing about
// whether the DB underneath it is still open — an open batch does NOT keep
// PebbleDB from closing — so every method that reaches through to the DB
// (Get, NewIterator, Commit) re-enters the store's close gate and re-checks.
// Set and Delete stay out of it: an indexed batch buffers them in its own
// skiplist and touches no DB state, which is why a closed store's batch still
// accepts writes and refuses only at Commit, matching the memory, file and
// objstore backends.
//
// Lock order is store.gate then mu, everywhere, and PebbleStorage.Close never
// takes mu.
type pebbleBatch struct {
	store      *PebbleStorage
	batch      *pebble.Batch
	mu         sync.Mutex
	closed     atomic.Bool
	syncWrites bool
	// borrowed marks a batch Stage wrapped around a batch its caller owns:
	// the caller commits or discards it, so Commit and Rollback refuse and
	// Close leaves it open.
	borrowed bool
}

// newBatch creates a new PebbleDB batch.
//
// The batch is INDEXED because storage.Batch requires read-your-own-writes:
// PebbleDB's indexed batch reads from the batch's pending writes layered over
// the DB, which is exactly the semantics the interface promises and is what
// keeps a Raft apply loop's entry grouping invisible in the resulting state. An
// indexed batch maintains a skiplist over its own contents, so writes cost more
// than a write-only batch; that cost buys the determinism and is paid only on
// the apply path, which is the one place that reads what it is writing.
func newBatch(s *PebbleStorage) storage.Batch {
	return &pebbleBatch{
		store:      s,
		batch:      s.db.NewIndexedBatch(),
		syncWrites: s.config.SyncWrites,
	}
}

// ErrBorrowedBatch is the refusal of Commit or Rollback on a batch Stage
// returned: the batch it stages into belongs to its caller, who commits or
// discards it with the rest of its work.
var ErrBorrowedBatch = errors.New("pebble: staged batch is committed by its owner")

// Stage returns a storage.Batch that stages its writes into b, an indexed
// batch over s's database that the caller owns and commits: its reads see
// b's writes over the committed data and pass s's seal check (an admitted
// view's reads pass its admission's), Commit and Rollback refuse with
// ErrBorrowedBatch, and Close leaves b open. A caller holding one admission
// across its whole effect stages every write under it this way, so a gate
// close cannot split the effect into a committed part and a refused part.
// A batch over another database (or one whose database cannot be told) is
// refused: every method of the returned batch fails with ErrForeignBatch.
func (s *PebbleStorage) Stage(b *pebble.Batch) storage.Batch {
	if !s.owns(b) {
		return foreignBatch{}
	}
	return &pebbleBatch{store: s, batch: b, borrowed: true}
}

// ErrForeignBatch is the refusal of a batch Stage was handed that is not
// over the staging store's database: its reads would see another database's
// data past this store's seal check, and its writes would land there.
var ErrForeignBatch = errors.New("pebble: staged batch belongs to another database")

// owns reports whether b is a batch over s's database. Pebble keeps a
// batch's database in an unexported field, so the binding is read through
// reflection; a batch whose database cannot be read (nil, a zero Batch, a
// Pebble whose Batch no longer carries the field) is not s's, so Stage
// refuses it rather than trust it.
func (s *PebbleStorage) owns(b *pebble.Batch) bool {
	if b == nil || s.db == nil {
		return false
	}
	f := reflect.ValueOf(b).Elem().FieldByName("db")
	if !f.IsValid() || f.Kind() != reflect.Pointer || f.IsNil() {
		return false
	}
	return f.Pointer() == reflect.ValueOf(s.db).Pointer()
}

// foreignBatch is the batch Stage returns for a batch over another
// database: every method refuses with ErrForeignBatch, and Close leaves the
// caller's batch alone.
type foreignBatch struct{}

var _ storage.Batch = foreignBatch{}

func foreignErr(op string) error { return &storage.BatchError{Op: op, Err: ErrForeignBatch} }

// Get refuses.
func (foreignBatch) Get([]byte) ([]byte, error) { return nil, foreignErr("get") }

// NewIterator returns an invalid iterator reporting the refusal.
func (foreignBatch) NewIterator(*storage.IteratorOptions) storage.Iterator {
	return &pebbleIterator{err: foreignErr("iterate")}
}

// Set refuses.
func (foreignBatch) Set(_, _ []byte) error { return foreignErr("set") }

// Delete refuses.
func (foreignBatch) Delete([]byte) error { return foreignErr("delete") }

// DeleteRange refuses.
func (foreignBatch) DeleteRange(_, _ []byte) error { return foreignErr("delete_range") }

// Commit refuses.
func (foreignBatch) Commit() error { return foreignErr("commit") }

// Rollback refuses.
func (foreignBatch) Rollback() error { return foreignErr("rollback") }

// Close does nothing: the caller owns the batch it handed Stage.
func (foreignBatch) Close() error { return nil }

// storeClosed reports whether the parent store has been closed. It is only
// reached from a batch that is itself still open, and every such batch came
// from newBatch, so store is set.
func (b *pebbleBatch) storeClosed() bool {
	return b.store.closed.Load()
}

// Get returns the value for key as the batch sees it: the batch's own pending
// write when it has one, otherwise the committed value from the database.
// Returns nil, nil when the key exists in neither, and nil, nil when the batch
// holds a pending delete for it.
func (b *pebbleBatch) Get(key []byte) ([]byte, error) {
	if b.closed.Load() {
		return nil, &storage.BatchError{Op: "get", Err: &storage.ClosedError{}}
	}
	if len(key) == 0 {
		return nil, &storage.BatchError{Op: "get", Err: storage.ErrEmptyKey}
	}

	b.store.gate.RLock()
	defer b.store.gate.RUnlock()
	if b.storeClosed() {
		return nil, &storage.BatchError{Op: "get", Err: &storage.ClosedError{}}
	}
	// An indexed batch reads through to the committed data, so a sealed
	// barrier refuses its reads as it refuses the store's.
	if err := b.store.readable(); err != nil {
		return nil, &storage.BatchError{Op: "get", Err: err}
	}

	b.store.beforeReadWait()
	b.mu.Lock()
	defer b.mu.Unlock()
	// The seal may have closed while the read waited for the batch.
	if err := b.store.readable(); err != nil {
		return nil, &storage.BatchError{Op: "get", Err: err}
	}

	var result []byte
	value, closer, err := b.batch.Get(key)
	if err == nil {
		result = make([]byte, len(value))
		copy(result, value)
		_ = closer.Close()
	}
	// A read that straddles the seal returns neither its value nor whether
	// the key was found.
	if sealErr := b.store.sealedAfterRead(result); sealErr != nil {
		return nil, &storage.BatchError{Op: "get", Err: sealErr}
	}
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, &storage.BatchError{Op: "get", Err: err}
	}
	return result, nil
}

// IteratesBounded implements storage.BoundedReader: an indexed batch's
// iterators step through the key space lazily.
func (b *pebbleBatch) IteratesBounded() bool { return true }

// NewIterator returns an iterator over the batch's pending writes layered on
// the database's committed contents.
func (b *pebbleBatch) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	if b.closed.Load() {
		return &pebbleIterator{err: &storage.BatchError{Op: "iterate", Err: &storage.ClosedError{}}}
	}

	b.store.gate.RLock()
	defer b.store.gate.RUnlock()
	if b.storeClosed() {
		return &pebbleIterator{err: &storage.BatchError{Op: "iterate", Err: &storage.ClosedError{}}}
	}
	if err := b.store.readable(); err != nil {
		return &pebbleIterator{sealed: err}
	}

	b.store.beforeReadWait()
	b.mu.Lock()
	defer b.mu.Unlock()
	// The seal may have closed while the iterator waited for the batch.
	if err := b.store.readable(); err != nil {
		return &pebbleIterator{sealed: err}
	}

	iter, err := b.batch.NewIter(buildIterOptions(opts))
	if err != nil {
		return &pebbleIterator{err: err}
	}
	return &pebbleIterator{iter: iter, store: b.store}
}

// Set adds a key-value pair to the batch.
func (b *pebbleBatch) Set(key, value []byte) error {
	if b.closed.Load() {
		return &storage.BatchError{Op: "set", Err: &storage.ClosedError{}}
	}
	if len(key) == 0 {
		return &storage.BatchError{Op: "set", Err: storage.ErrEmptyKey}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.batch.Set(key, value, pebble.NoSync); err != nil {
		return &storage.BatchError{Op: "set", Err: err}
	}
	return nil
}

// Delete adds a key deletion to the batch.
func (b *pebbleBatch) Delete(key []byte) error {
	if b.closed.Load() {
		return &storage.BatchError{Op: "delete", Err: &storage.ClosedError{}}
	}
	if len(key) == 0 {
		return &storage.BatchError{Op: "delete", Err: storage.ErrEmptyKey}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.batch.Delete(key, pebble.NoSync); err != nil {
		return &storage.BatchError{Op: "delete", Err: err}
	}
	return nil
}

// DeleteRange adds a range tombstone over [start, end) to the batch. An empty
// end is unbounded, and is closed past the last key the batch sees, pending
// writes included; finding that key reads the database, so the unbounded form
// enters the store's close gate where a bounded one, like Set, does not.
func (b *pebbleBatch) DeleteRange(start, end []byte) error {
	if b.closed.Load() {
		return &storage.BatchError{Op: "delete_range", Err: &storage.ClosedError{}}
	}
	if err := storage.ValidateRange(start, end); err != nil {
		return &storage.BatchError{Op: "delete_range", Err: err}
	}

	if len(end) == 0 {
		b.store.gate.RLock()
		defer b.store.gate.RUnlock()
		if b.storeClosed() {
			return &storage.BatchError{Op: "delete_range", Err: &storage.ClosedError{}}
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if len(end) == 0 {
		// The bounding read sees the store through the batch: the seal
		// lease comes before it, so a sealed store refuses alike whether
		// or not the range holds keys.
		adm, err := b.store.admit()
		if err != nil {
			return &storage.BatchError{Op: "delete_range", Err: err}
		}
		defer adm.Done()
		if end, err = unboundedRangeEnd(b.batch, start); err != nil {
			return &storage.BatchError{Op: "delete_range", Err: err}
		}
		// The barrier may have sealed while the bound was read: refuse
		// before the bound is used or the batch is touched, empty range
		// or not.
		if err := b.store.admittedAfterRead(adm); err != nil {
			return &storage.BatchError{Op: "delete_range", Err: err}
		}
		if end == nil {
			return nil
		}
	}
	if err := b.batch.DeleteRange(start, end, pebble.NoSync); err != nil {
		return &storage.BatchError{Op: "delete_range", Err: err}
	}
	return nil
}

// Commit atomically applies all batched operations. The batch is
// considered closed after a successful commit.
func (b *pebbleBatch) Commit() error {
	if b.closed.Load() {
		return &storage.BatchError{Op: "commit", Err: &storage.ClosedError{}}
	}
	if b.borrowed {
		return &storage.BatchError{Op: "commit", Err: ErrBorrowedBatch}
	}

	b.store.gate.RLock()
	defer b.store.gate.RUnlock()
	if b.storeClosed() {
		return &storage.BatchError{Op: "commit", Err: &storage.ClosedError{}}
	}

	b.store.casMu.RLock()
	defer b.store.casMu.RUnlock()

	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.store.durably(b.syncWrites, b.batch.Commit); err != nil {
		return &storage.BatchError{Op: "commit", Err: err}
	}
	b.closed.Store(true)
	return nil
}

// Rollback discards all batched operations without applying them.
// The batch is considered closed after rollback.
func (b *pebbleBatch) Rollback() error {
	if b.closed.Load() {
		return &storage.BatchError{Op: "rollback", Err: &storage.ClosedError{}}
	}
	if b.borrowed {
		return &storage.BatchError{Op: "rollback", Err: ErrBorrowedBatch}
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.batch.Close(); err != nil {
		return &storage.BatchError{Op: "rollback", Err: err}
	}
	b.closed.Store(true)
	return nil
}

// Close releases resources held by the batch. If the batch was neither
// committed nor rolled back, it performs an implicit rollback.
// Calling Close on an already-closed batch is a no-op.
func (b *pebbleBatch) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	if b.borrowed {
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if err := b.batch.Close(); err != nil {
		return &storage.BatchError{Op: "close", Err: err}
	}
	return nil
}
