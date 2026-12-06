// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package database

import (
	"bytes"
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// Compile-time check that StandaloneBackend implements Backend.
var _ Backend = (*StandaloneBackend)(nil)

// Compile-time proof that StandaloneBackend satisfies AtomicBackend.
//
// It is the backend EmbeddedBackendFactory.Create and Manager return for every
// non-raft database, so without it BackendKVService's capability assertion
// failed and PutIfAbsent, CompareAndSwap and CompareAndDelete refused on the
// whole dedicated-store path (go-qrdb#466). The assertion sits beside the
// methods so dropping one is a compile error rather than a runtime refusal
// discovered by a caller.
var _ AtomicBackend = (*StandaloneBackend)(nil)

// RangeIteratorError is returned when the iterator encounters an error
// during a Range scan.
type RangeIteratorError struct {
	Err error
}

// Error returns a human-readable description of the iterator failure.
func (e *RangeIteratorError) Error() string {
	return "database: range iterator error: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *RangeIteratorError) Unwrap() error {
	return e.Err
}

// StandaloneBackend implements the Backend interface by delegating directly
// to a storage.Storage instance. It is used for memory, file, and pebble
// backends that do not require Raft consensus.
//
// # Atomicity
//
// StandaloneBackend is an AtomicBackend. The guarded verbs are a read followed
// by a write, made indivisible by writeMu, which is the genuine mechanism for a
// single-process local engine: there is no second process to race with, so
// excluding every other writer in this one is the whole of the problem.
//
// That only holds because EVERY write on the type takes the same mutex -- the
// unguarded Put, Delete and Batch as much as the three guarded verbs. A write
// that skipped it could land between a guarded operation's read and its write,
// and the guarantee would be advisory: PutIfAbsent would overwrite a value
// written after its check, and CompareAndDelete would remove a replacement it
// never compared against. An advisory guarantee is worse than a refusal,
// because a refusal is at least honest about what the caller did not get.
//
// The scope of the guarantee within one process is writes through this Backend,
// which is the whole of the store's writers by construction: the store is
// created and handed to NewStandaloneBackend by a factory that keeps no
// reference to it (see EmbeddedBackendFactory.Create and
// Manager.openBarrierMetaBackend), and the backend is thereafter the store's
// sole owner.
//
// Across processes it is the store's guarantee, not writeMu's. A store that more
// than one process can open (the file engine) implements storage.Exclusive, and
// the guarded verbs then run their read-check-write under its cross-process
// write lock, while the store takes the same lock for every unguarded write, so
// two processes sharing one directory cannot both pass a guard. A store that
// implements neither is single-owner and writeMu is all it needs.
type StandaloneBackend struct {
	store storage.Storage

	// writeMu serializes every write on this backend. See the Atomicity
	// section above: it is what makes the guarded verbs indivisible, and it is
	// only sound because the unguarded writes take it too.
	writeMu sync.Mutex
}

// NewStandaloneBackend creates a new StandaloneBackend wrapping the given
// storage.Storage instance.
func NewStandaloneBackend(store storage.Storage) *StandaloneBackend {
	return &StandaloneBackend{store: store}
}

// Get retrieves a value by key. The context is accepted for interface
// compatibility but is unused by the standalone backend.
func (b *StandaloneBackend) Get(_ context.Context, key []byte) ([]byte, error) {
	return b.store.Get(key)
}

// Put stores a key-value pair. The context is accepted for interface
// compatibility but is unused by the standalone backend.
//
// It takes writeMu so it cannot land BETWEEN a guarded operation's read and
// its write. Without that the guarded verbs would be advisory rather than
// atomic -- see the Atomicity section on StandaloneBackend.
func (b *StandaloneBackend) Put(_ context.Context, key, value []byte) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return b.store.Set(key, value)
}

// Delete removes a key. The context is accepted for interface compatibility
// but is unused by the standalone backend.
//
// It takes writeMu for the same reason Put does: an unguarded delete inside a
// guarded operation's window would un-decide what that operation decided.
func (b *StandaloneBackend) Delete(_ context.Context, key []byte) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return b.store.Delete(key)
}

func (b *StandaloneBackend) DeleteRange(_ context.Context, start, end []byte) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return b.store.DeleteRange(start, end)
}

// guarded runs a guarded verb's read-check-write indivisibly. It takes writeMu,
// and when the store is shared between processes (it implements
// storage.Exclusive, as the file engine does) it runs fn under the store's
// cross-process write lock as well, so no writer in another process can land
// between the read and the write. The store hands fn a ReadWriter that does not
// take the lock a second time; for a store that is not shared, fn gets the
// store itself and writeMu is the whole of the exclusion. Before fn reads, it
// settles any commit the store left pending (settlePending), so fn's read sees
// the state its own write lands on.
func (b *StandaloneBackend) guarded(fn func(storage.ReadWriter) error) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	if err := b.settlePending(); err != nil {
		return err
	}
	if x, ok := b.store.(storage.Exclusive); ok {
		return x.Exclusive(fn)
	}
	return fn(b.store)
}

// settlePending settles a commit the store left pending, when the store can
// have one (it implements storage.PendingSettler); for any other store it does
// nothing. The caller holds writeMu, so no write of this backend lands between
// the settle and the caller's read.
func (b *StandaloneBackend) settlePending() error {
	if s, ok := b.store.(storage.PendingSettler); ok {
		return s.SettlePending()
	}
	return nil
}

// PutIfAbsent stores value under key only when the key is absent, reporting
// whether this call created it.
//
// The check and the write are one operation because writeMu excludes every
// other writer on this backend for their duration. storage.Storage.Get returns
// nil, nil for a missing key, so a nil value is the absence signal -- Exists is
// not used because it would be a second trip through the store for an answer
// Get already carries.
func (b *StandaloneBackend) PutIfAbsent(_ context.Context, key, value []byte) (bool, error) {
	var stored bool
	err := b.guarded(func(rw storage.ReadWriter) error {
		current, err := rw.Get(key)
		if err != nil {
			return err
		}
		if current != nil {
			return nil
		}
		if err := rw.Set(key, value); err != nil {
			return err
		}
		stored = true
		return nil
	})
	return stored && err == nil, err
}

// CompareAndDelete removes key only when its stored value still equals
// expected, reporting whether this call removed it. The same mutex that makes
// PutIfAbsent indivisible makes the compare and the delete one operation here.
func (b *StandaloneBackend) CompareAndDelete(_ context.Context, key, expected []byte) (bool, error) {
	var deleted bool
	err := b.guarded(func(rw storage.ReadWriter) error {
		current, err := rw.Get(key)
		if err != nil {
			return err
		}
		if current == nil || !bytes.Equal(current, expected) {
			return nil
		}
		if err := rw.Delete(key); err != nil {
			return err
		}
		deleted = true
		return nil
	})
	return deleted && err == nil, err
}

// CompareAndSwap replaces key's value with next only when its stored value
// still equals expected, reporting whether this call replaced it. An absent key
// is left absent -- a swap is not a create (go-qrdb#56).
func (b *StandaloneBackend) CompareAndSwap(_ context.Context, key, expected, next []byte) (bool, error) {
	var swapped bool
	err := b.guarded(func(rw storage.ReadWriter) error {
		current, err := rw.Get(key)
		if err != nil {
			return err
		}
		if current == nil || !bytes.Equal(current, expected) {
			return nil
		}
		if err := rw.Set(key, next); err != nil {
			return err
		}
		swapped = true
		return nil
	})
	return swapped && err == nil, err
}

// HasGuardedBatch reports whether PutAllIfAllUnchanged can apply here. A
// store shared between processes (storage.Exclusive, the file engine) is
// refused: its cross-process lock hands the caller a ReadWriter with no
// batch, so the guards and a multi-key commit cannot be made one operation.
func (b *StandaloneBackend) HasGuardedBatch() bool {
	_, shared := b.store.(storage.Exclusive)
	return !shared
}

// PutAllIfAllUnchanged applies every write in one store batch, and only while
// every guard holds. The guards are read and the batch is built and committed
// under writeMu, which every write on this backend takes, so no writer lands
// between the check and the commit; the batch's own commit makes the writes
// all-or-nothing. A guard that does not hold leaves the store untouched.
//
// Before the first guard is read, a commit the store left pending (the
// object-store engine's journal after a failed batch) is settled, so the
// guards are judged against the state this batch's commit lands on, not the
// state before the pending commit replays. The settle, the guard reads and the
// commit all run under writeMu, and this backend is the store's sole owner, so
// no commit can fail and leave a new commit pending between the settle and
// batch.Commit. A settle that fails returns its error with the store
// untouched.
//
// A crash is all-or-nothing too. The writes reach the engine only as the one
// batch commit, never key by key, so a process that stops at any point in the
// call, before, during or after the commit, leaves a store that, reopened on
// the same directory, holds every write of the batch or none of them, never
// part of it. Once the call returns applied=true the batch is durable: the
// engine has synced its commit (the Pebble store syncs its WAL before it
// acknowledges a write), so a reopen after a crash holds every write.
func (b *StandaloneBackend) PutAllIfAllUnchanged(_ context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if !b.HasGuardedBatch() {
		return false, &kvstore.GuardedBatchUnsupportedError{Err: seal.ErrGuardedBatchUnsupported}
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	if err := b.settlePending(); err != nil {
		return false, err
	}

	for _, g := range guards {
		current, err := b.store.Get([]byte(g.Key))
		if err != nil {
			return false, err
		}
		if g.Value == nil {
			if current != nil {
				return false, nil
			}
			continue
		}
		if current == nil || !bytes.Equal(current, g.Value) {
			return false, nil
		}
	}
	if len(writes) == 0 {
		return true, nil
	}
	// Closing an uncommitted batch discards it, so an early return below
	// leaves the store untouched.
	batch := b.store.Batch()
	defer func() { _ = batch.Close() }()
	for _, w := range writes {
		var err error
		if w.Delete {
			err = batch.Delete([]byte(w.Key))
		} else {
			err = batch.Set([]byte(w.Key), w.Value)
		}
		if err != nil {
			return false, err
		}
	}
	if err := batch.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// List returns all keys matching the given prefix as strings. The context
// is accepted for interface compatibility but is unused by the standalone
// backend.
func (b *StandaloneBackend) List(_ context.Context, prefix string) ([]string, error) {
	rawKeys, err := b.store.List([]byte(prefix))
	if err != nil {
		return nil, err
	}
	keys := make([]string, len(rawKeys))
	for i, k := range rawKeys {
		keys[i] = string(k)
	}
	return keys, nil
}

// Range scans keys in [start, end) with an optional limit. A zero limit
// returns all matching keys. Defensive copies are made of the iterator's
// key and value slices since they are only valid until the next iterator
// operation.
func (b *StandaloneBackend) Range(_ context.Context, start, end []byte, limit int) ([]KeyValue, error) {
	iter := b.store.NewIterator(&storage.IteratorOptions{
		LowerBound: start,
		UpperBound: end,
	})
	defer func() { _ = iter.Close() }()

	var results []KeyValue
	for valid := iter.SeekToFirst(); valid; valid = iter.Next() {
		key := make([]byte, len(iter.Key()))
		copy(key, iter.Key())

		value := make([]byte, len(iter.Value()))
		copy(value, iter.Value())

		results = append(results, KeyValue{Key: key, Value: value})

		if limit > 0 && len(results) >= limit {
			break
		}
	}

	if err := iter.Error(); err != nil {
		return nil, &RangeIteratorError{Err: err}
	}

	return results, nil
}

// Batch applies multiple operations atomically. Each BatchOp is dispatched
// by its Op field: BatchOpPut calls Set on the batch, and BatchOpDelete
// calls Delete. If Commit fails, Rollback is attempted. The batch is
// always closed via defer regardless of outcome.
//
// The all-or-nothing property is still the store batch's own: writeMu does not
// create it and removing the lock would not weaken it. What the lock adds is
// exclusion in the other direction -- a batch carrying key K can no longer
// commit inside a guarded operation on K, which is the window that would have
// made the guarded verbs advisory. The batch is built and committed inside the
// lock rather than only committed under it, because a batch reads its own
// writes and building it outside would let the two interleave.
func (b *StandaloneBackend) Batch(_ context.Context, ops []BatchOp) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()

	batch := b.store.Batch()
	defer func() { _ = batch.Close() }()

	for _, op := range ops {
		var err error
		switch op.Op {
		case BatchOpPut:
			err = batch.Set(op.Key, op.Value)
		case BatchOpDelete:
			err = batch.Delete(op.Key)
		}
		if err != nil {
			_ = batch.Rollback()
			return err
		}
	}

	if err := batch.Commit(); err != nil {
		_ = batch.Rollback()
		return err
	}
	return nil
}

// Close releases all resources held by the underlying storage.
func (b *StandaloneBackend) Close() error {
	return b.store.Close()
}

// backendReclaimer is a Backend whose store may hold data outside the node's
// data directory; a drop reclaims it (Manager.drop, step 2).
type backendReclaimer interface {
	Reclaim() error
}

// Reclaim deletes the data the store holds outside the node's data directory
// when it keeps any there (storage.Reclaimer: the object-storage engine). A
// store held wholly inside that directory has nothing to reclaim: the drop
// that removes the directory removes its data.
func (b *StandaloneBackend) Reclaim() error {
	r, ok := b.store.(storage.Reclaimer)
	if !ok {
		return nil
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return r.Reclaim()
}

// backendReleaser is a store or Backend that owns a provider namespace
// outside the node's data directory (the object-storage engine, and the
// backends that forward to it): ReleaseOwner gives the namespace up, and
// ReleaseClaim gives back what an open claimed. A drop releases the
// namespace after the catalog delete (Manager.drop), and a failed create
// gives back its open's claim (createUndo.run): a namespace claimed new is
// released, an owner marker written onto existing data is removed. The
// retried release of a claim on existing data (releaseEntry.ClaimOnly)
// opens no backend: ObjectStorageMarkerReleaser.
type backendReleaser interface {
	ReleaseOwner() error
	ReleaseClaim() error
	// FreshlyClaimed reports that the open claimed a namespace that held no
	// object: a failed give-back's recorded release may reclaim it whole.
	FreshlyClaimed() bool
}

// FreshlyClaimed forwards backendReleaser.FreshlyClaimed; a store with no
// namespace of its own claimed none.
func (b *StandaloneBackend) FreshlyClaimed() bool {
	r, ok := b.store.(backendReleaser)
	return ok && r.FreshlyClaimed()
}

// ReleaseOwner forwards backendReleaser.ReleaseOwner; a store with no
// namespace of its own has nothing to release.
func (b *StandaloneBackend) ReleaseOwner() error {
	r, ok := b.store.(backendReleaser)
	if !ok {
		return nil
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return r.ReleaseOwner()
}

// ReleaseClaim forwards backendReleaser.ReleaseClaim; a store with no
// namespace of its own has no claim to give back.
func (b *StandaloneBackend) ReleaseClaim() error {
	r, ok := b.store.(backendReleaser)
	if !ok {
		return nil
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	return r.ReleaseClaim()
}
