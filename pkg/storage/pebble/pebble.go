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
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/internal/boundediter"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch"
)

// boundedIteration marks PebbleStorage's iterators as lazy under an
// unexported field name, so the mark adds nothing to its public API.
type boundedIteration = boundediter.Marker

// The mark is read only at run time (boundediter.Marked asserts an
// unexported method on the store), which the unused linter cannot see; this
// selects the embedded field at compile time so the mark counts as used.
var _ = func(s *PebbleStorage) boundedIteration { return s.boundedIteration }

// Compile-time interface assertion.
var (
	_ storage.Storage = (*PebbleStorage)(nil)
	_ storage.Syncer  = (*PebbleStorage)(nil)
)

// PebbleStorage implements storage.Storage backed by PebbleDB.
// It provides persistent key-value storage with batch writes, iterators,
// and point-in-time snapshots for the Raft state machine layer.
//
// Thread safety: PebbleDB handles its own internal synchronization.
// Concurrent read and write capacity is bounded by semaphore channels.
//
// # Why Close is ordered against every operation
//
// PebbleDB answers a use-after-close with panic(pebble.ErrClosed), not an
// error — deliberately, to make illegal concurrent use during Close loud
// (pebble/db.go, applyInternal). A bare `if s.closed.Load()` guard is
// therefore not enough: the check and the DB call are two steps, and a Close
// that lands between them turns an ordinary shutdown race into a panic with
// no typed value to match (go-qrdb#371).
//
// gate closes that window. Every method that touches s.db holds gate.RLock
// across BOTH its closed check and its DB call; Close holds gate.Lock, so it
// cannot release the DB while an operation is inside that window and no
// operation can enter after it. That makes the check binding rather than
// advisory, which is what lets this layer return a typed *storage.ClosedError
// instead of recovering a panic and classifying it by text.
//
// gate is a reader-counter, which is precisely what the lock-free form of this
// would be: sync.RWMutex.RLock is a single atomic add on the uncontended path
// and it already carries the drain-on-close wait, so hand-rolling it with
// atomics would reproduce sync.RWMutex with more code and no fast path.
type PebbleStorage struct {
	// Its iterators step through the key space lazily
	// (storage.IteratesBounded).
	boundedIteration

	*pebbleCore
	// adm, set on a view Admitted made, is the admitted operation the
	// view's reads are made for: they pass its seal check rather than the
	// store's public one. Nil on the store itself.
	adm *Admission
	// commits marks the view Batch made for adm's own commit (see
	// Admission.claimCommit): only its writes skip a fresh admission.
	commits bool
}

// pebbleCore is the state a PebbleStorage and every view Admitted makes of
// it share: one database, one close gate, one set of locks and slots.
type pebbleCore struct {
	db     *pebble.DB
	config *Config
	gate   sync.RWMutex
	// casMu makes CompareAndSwap atomic against every other writer: Set,
	// Delete, DeleteRange and batch commits hold it shared, CompareAndSwap
	// exclusive.
	// Lock order is gate, then casMu.
	casMu  sync.RWMutex
	closed atomic.Bool
	// iters holds every open store and snapshot iterator over the
	// database, so Close can release them before it
	// closes the database: an iterator held across Close (a hub replay)
	// must not touch the database after it is gone, and Pebble reports an
	// iterator still open at DB.Close as leaked. itersMu guards it; lock
	// order is gate, then itersMu.
	itersMu  sync.Mutex
	iters    map[*pebbleIterator]struct{}
	readSem  chan struct{}
	writeSem chan struct{}
	// syncs times every write committed with pebble.Sync.
	syncs *syncwatch.Observer
	// seals makes a sealed at-rest barrier under the store a typed error;
	// nil for a store over a database opened elsewhere (NewFromDB).
	seals *SealWatch
	// walOff records that the database refused a synced write because its
	// WAL is disabled. A store over a database opened elsewhere (NewFromDB)
	// has no Config.DisableWAL to read, so Sync learns the mode from the
	// database itself on first use.
	walOff atomic.Bool
	// hook binds extra behaviour around the open (WithOpenHook), such as
	// remotelsm.WithRemote's remote SSTable storage; nil for a plain local
	// store. New reads it before it opens the database.
	hook OpenHook
	// readHooks are test seams around a read; nil outside the package's
	// tests.
	readHooks *readHooks
}

// readHooks lets the package's tests stop a read at the points where a
// seal can close under it: wait runs just before the read blocks on its
// slot (readSem, or a batch's mutex), done just after the read and
// before its last seal check, and step before each step of a List checks
// the seal.
type readHooks struct {
	wait func()
	done func()
	step func()
}

// beforeListStep runs the step hook, if any.
func (s *PebbleStorage) beforeListStep() {
	if s.readHooks != nil && s.readHooks.step != nil {
		s.readHooks.step()
	}
}

// beforeReadWait runs the wait hook, if any.
func (s *PebbleStorage) beforeReadWait() {
	if s.readHooks != nil && s.readHooks.wait != nil {
		s.readHooks.wait()
	}
}

// sealedAfterRead reports a seal that closed while a read was in flight,
// wiping every value the read produced: a read that straddles a seal
// returns the *SealedError and nothing it read.
func (s *PebbleStorage) sealedAfterRead(values ...[]byte) error {
	if s.readHooks != nil && s.readHooks.done != nil {
		s.readHooks.done()
	}
	if err := s.readable(); err != nil {
		for _, v := range values {
			clear(v)
		}
		return err
	}
	return nil
}

// admittedAfterRead is sealedAfterRead for a write that read under its own
// admission (a compare-and-swap, an unbounded range delete): the drain waits
// on adm, so only a sealed barrier (or a sealed episode that began since
// adm was admitted) refuses, and the write after the read is refused with it.
func (s *PebbleStorage) admittedAfterRead(adm *Admission) error {
	if s.readHooks != nil && s.readHooks.done != nil {
		s.readHooks.done()
	}
	return adm.writable()
}

// errWALDisabled is the message Pebble's commit path returns, before it
// touches the WAL or the memtable, for a synced write on a database opened
// with DisableWAL. Pebble does not export it as a sentinel.
const errWALDisabled = "pebble: WAL disabled"

// Option configures a PebbleStorage built by New or NewFromDB.
type Option func(*PebbleStorage)

// WithSyncObserver sets the observer that times the store's synced writes.
// The default records them in qrdb_storage_sync_duration_seconds{backend=
// "pebble"} and warns on a slow one; callers that know the database or
// shard pass one whose attributes name it.
func WithSyncObserver(o *syncwatch.Observer) Option {
	return func(s *PebbleStorage) {
		if o != nil {
			s.syncs = o
		}
	}
}

// WithSealWatch makes the store take w's quiesce lease around every durable
// write, so a seal drains them. NewFromDB callers that wrap a sealed store's
// db pass its watch here; a nil watch leaves writes unleased.
func WithSealWatch(w *SealWatch) Option {
	return func(s *PebbleStorage) {
		if w != nil {
			s.seals = w
		}
	}
}

func (s *PebbleStorage) apply(opts []Option) *PebbleStorage {
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// durably runs write with pebble.Sync when synced is set, timing it, and
// with pebble.NoSync otherwise. A failed sync is timed too: a disk that
// fails slowly is as much a stall as one that succeeds slowly.
//
// A write refused by a sealed barrier fails with a *SealedError before it
// reaches Pebble, which would panic were the barrier to refuse the WAL file a
// full memtable rotates to. An admitted write holds the store's quiesce lease
// until it returns, so a Seal waits for it before the key leaves memory.
func (s *PebbleStorage) durably(synced bool, write func(*pebble.WriteOptions) error) error {
	if a := s.adm; a.live() && a.watch() == s.seals {
		// No write of the admitted operation lands once the episode it was
		// admitted in has begun: a seal under the admission refuses its
		// writes even once a resume ends the episode.
		if err := a.writable(); err != nil {
			return err
		}
		// The admission covers one write, the operation's own commit: the
		// batch its first view opened, whose owner holds the drain until
		// it commits. That commit goes ahead after the gate closes.
		if s.commits {
			return s.writeAdmitted(synced, write)
		}
		// Any other write through the view (a Set, a Delete, another
		// batch's commit) is admitted as a public write is, below, and so
		// refused once the gate closes.
	}
	adm, err := s.seals.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	return s.writeAdmitted(synced, write)
}

// admit takes the seal lease for work that reads before it writes
// (CompareAndSwap, an unbounded DeleteRange), so the read, the decision
// and the write happen under one lease: a sealed store refuses the work
// before the read, whatever the store holds. The caller calls the returned
// Admission's Done after its write, and writes through writeAdmitted, never
// durably.
func (s *PebbleStorage) admit() (*Admission, error) {
	return s.seals.Admit()
}

// writeAdmitted runs write as durably does, under a seal lease the caller
// already holds (see admit).
func (s *PebbleStorage) writeAdmitted(synced bool, write func(*pebble.WriteOptions) error) error {
	if !synced {
		return write(pebble.NoSync)
	}
	start := s.syncs.Now()
	err := write(pebble.Sync)
	s.syncs.Since(start)
	return err
}

// New creates a new PebbleDB storage instance. The config is validated,
// defaults applied, and the database opened at config.DataDir.
// OpenHook binds extra behaviour around New's open of the database. It
// lets a package outside pkg/storage/pebble (remotelsm, for remote SSTable
// storage) extend the open without pkg/storage/pebble importing what that
// package needs, so a lean standalone embedder does not compile it.
type OpenHook interface {
	// Validate refuses a configuration the hook cannot open. New calls it
	// before it creates any file and returns its error as is.
	Validate(config *Config) error
	// Apply edits the options New passes to Open.
	Apply(o *pebble.Options)
	// AfterOpen runs after Open on a store that is not ReadOnly. fs is the
	// options' FS (vfs.Default when unset) and dir is Config.DataDir. On an
	// error New closes the seal watch and the database and returns a
	// *storage.OpError.
	AfterOpen(db *pebble.DB, fs vfs.FS, dir string) error
}

// WithOpenHook binds h around New's open of the database. WithOpenHook has
// no effect on NewFromDB. Given more than once, the hooks run in the order
// given.
func WithOpenHook(h OpenHook) Option {
	return func(s *PebbleStorage) {
		if s.hook != nil {
			s.hook = hookPair{s.hook, h}
			return
		}
		s.hook = h
	}
}

// hookPair runs two hooks as one: the first given runs first, and an error
// from it ends the step.
type hookPair [2]OpenHook

// Validate implements OpenHook.
func (p hookPair) Validate(config *Config) error {
	if err := p[0].Validate(config); err != nil {
		return err
	}
	return p[1].Validate(config)
}

// Apply implements OpenHook.
func (p hookPair) Apply(o *pebble.Options) {
	p[0].Apply(o)
	p[1].Apply(o)
}

// AfterOpen implements OpenHook.
func (p hookPair) AfterOpen(db *pebble.DB, fs vfs.FS, dir string) error {
	if err := p[0].AfterOpen(db, fs, dir); err != nil {
		return err
	}
	return p[1].AfterOpen(db, fs, dir)
}

func New(config *Config, opts ...Option) (*PebbleStorage, error) {
	if config == nil {
		return nil, &ConfigError{Field: "config", Message: "is required"}
	}

	if err := config.Validate(); err != nil {
		return nil, err
	}
	config = config.WithDefaults()

	s := &PebbleStorage{pebbleCore: &pebbleCore{
		config:   config,
		readSem:  make(chan struct{}, config.MaxConcurrentReads),
		writeSem: make(chan struct{}, config.MaxConcurrentWrites),
		syncs:    syncwatch.ForStorage(syncwatch.BackendPebble, syncwatch.WithAttrs(slog.String("dir", config.DataDir))),
	}}
	s.apply(opts)

	pebbleOpts := config.ToPebbleOptions()
	if s.hook != nil {
		if err := s.hook.Validate(config); err != nil {
			return nil, err
		}
		s.hook.Apply(pebbleOpts)
	}

	db, seals, err := Open(config.DataDir, pebbleOpts, nil)
	if err != nil {
		return nil, &storage.OpError{Op: "open", Err: err}
	}
	if s.hook != nil && !config.ReadOnly {
		fs := pebbleOpts.FS
		if fs == nil {
			fs = vfs.Default
		}
		if err := s.hook.AfterOpen(db, fs, config.DataDir); err != nil {
			// Close the seal watch first: it unregisters the quiesce lease
			// Open registered, which the failed open would otherwise leak.
			seals.Close()
			_ = db.Close()
			return nil, &storage.OpError{Op: "open", Err: err}
		}
	}
	s.db = db
	// A WithSealWatch option still overrides the watch Open made.
	if s.seals == nil {
		s.seals = seals
	}
	return s, nil
}

// NewFromDB wraps an existing PebbleDB instance as a storage.Storage.
// The caller retains ownership of the DB lifecycle. Calling Close() on the
// returned PebbleStorage will close the underlying DB, so coordinate
// accordingly. SyncWrites controls whether batch commits use pebble.Sync
// or pebble.NoSync. WithOpenHook has no effect here: the database is already
// open.
func NewFromDB(db *pebble.DB, syncWrites bool, opts ...Option) *PebbleStorage {
	s := &PebbleStorage{pebbleCore: &pebbleCore{
		db: db,
		config: &Config{
			SyncWrites:          syncWrites,
			MaxConcurrentReads:  100,
			MaxConcurrentWrites: 100,
		},
		readSem:  make(chan struct{}, 100),
		writeSem: make(chan struct{}, 100),
		syncs:    syncwatch.ForStorage(syncwatch.BackendPebble),
	}}
	return s.apply(opts)
}

// Admitted returns a view of s for the operation a admitted: the same
// database, close gate, locks and slots, but its reads (and the reads of
// its batches, iterators and snapshots) pass a's seal check, so they are
// served after the seal's gate closes while a holds the drain open, and
// every other reader of s is refused. Once a is done the view's reads are
// s's public reads again, so a component the work built over the view (an
// engine a recovery re-creates) may keep it. Of the writes through the view,
// a's admission covers only the admitted operation's own commit: the first
// batch any view of a opens (Batch), which commits after the gate closes
// while a is live, the drain waiting for it. Every other write through the
// view (a Set, a Delete, a DeleteRange, a compare-and-swap, a Sync, another
// batch's commit) takes its own admission as s's writes do, so it is
// refused once the gate closes. No write of a lands once a sealed episode
// has begun since a was admitted, even after a resume. An admission only admits reads of the store whose watch
// issued it: a nil a, or one another store's watch issued, returns the
// store's public view (s itself, or a fresh unadmitted view when s is an
// admitted view), whose reads are refused once the gate closes, since the
// drain does not wait for a lease held on another store.
func (s *PebbleStorage) Admitted(a *Admission) *PebbleStorage {
	if a == nil || s.seals == nil || a.watch() != s.seals {
		if s.adm != nil {
			return &PebbleStorage{pebbleCore: s.pebbleCore}
		}
		return s
	}
	return &PebbleStorage{pebbleCore: s.pebbleCore, adm: a}
}

// Get retrieves the value for the given key. Returns a copy that is safe
// to retain. Returns nil, nil when the key does not exist per the
// storage.Storage contract.
func (s *PebbleStorage) Get(key []byte) ([]byte, error) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return nil, &storage.ClosedError{}
	}
	if len(key) == 0 {
		return nil, storage.ErrEmptyKey
	}
	if err := s.readable(); err != nil {
		return nil, err
	}

	s.beforeReadWait()
	s.readSem <- struct{}{}
	defer func() { <-s.readSem }()
	// The seal may have closed while the read waited for its slot.
	if err := s.readable(); err != nil {
		return nil, err
	}

	var result []byte
	value, closer, err := s.db.Get(key)
	if err == nil {
		result = make([]byte, len(value))
		copy(result, value)
		_ = closer.Close()
	}
	// Nor is a read that straddles the seal served: not its value, not
	// whether the key was found.
	if sealErr := s.sealedAfterRead(result); sealErr != nil {
		return nil, sealErr
	}
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, &storage.OpError{Op: "get", Err: err}
	}
	return result, nil
}

// Set stores a key-value pair. Uses pebble.NoSync by default since
// the Raft WAL provides durability. Honors Config.SyncWrites when set.
func (s *PebbleStorage) Set(key, value []byte) error {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return &storage.ClosedError{}
	}
	if len(key) == 0 {
		return storage.ErrEmptyKey
	}

	s.casMu.RLock()
	defer s.casMu.RUnlock()
	s.writeSem <- struct{}{}
	defer func() { <-s.writeSem }()

	if err := s.durably(s.config.SyncWrites, func(o *pebble.WriteOptions) error {
		return s.db.Set(key, value, o)
	}); err != nil {
		return &storage.OpError{Op: "set", Err: err}
	}
	return nil
}

// Delete removes a key-value pair. Deleting a non-existent key is a no-op.
func (s *PebbleStorage) Delete(key []byte) error {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return &storage.ClosedError{}
	}
	if len(key) == 0 {
		return storage.ErrEmptyKey
	}

	s.casMu.RLock()
	defer s.casMu.RUnlock()
	s.writeSem <- struct{}{}
	defer func() { <-s.writeSem }()

	if err := s.durably(s.config.SyncWrites, func(o *pebble.WriteOptions) error {
		return s.db.Delete(key, o)
	}); err != nil {
		return &storage.OpError{Op: "delete", Err: err}
	}
	return nil
}

// DeleteRange removes every key in [start, end) with one range tombstone. An
// empty end is unbounded: the range runs to the end of the keyspace.
func (s *PebbleStorage) DeleteRange(start, end []byte) error {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return &storage.ClosedError{}
	}
	if err := storage.ValidateRange(start, end); err != nil {
		return err
	}

	s.casMu.RLock()
	defer s.casMu.RUnlock()
	s.writeSem <- struct{}{}
	defer func() { <-s.writeSem }()

	// An empty end reads the last key to bound the range: the seal lease
	// comes before that read, so a sealed store refuses alike whether or
	// not the range holds keys.
	adm, err := s.admit()
	if err != nil {
		return &storage.OpError{Op: "delete_range", Err: err}
	}
	defer adm.Done()
	if len(end) == 0 {
		if end, err = unboundedRangeEnd(s.db, start); err != nil {
			return &storage.OpError{Op: "delete_range", Err: err}
		}
		// The barrier may have sealed while the bound was read: the
		// delete admitted before that read must not land past the seal,
		// and an empty range read under a seal reports it alike.
		if err := s.admittedAfterRead(adm); err != nil {
			return &storage.OpError{Op: "delete_range", Err: err}
		}
		if end == nil {
			return nil
		}
	}
	if err := s.writeAdmitted(s.config.SyncWrites, func(o *pebble.WriteOptions) error {
		return s.db.DeleteRange(start, end, o)
	}); err != nil {
		return &storage.OpError{Op: "delete_range", Err: err}
	}
	return nil
}

// unboundedRangeEnd returns an exclusive end that covers every key r holds at
// or after start, or nil when it holds none. A range tombstone needs a finite
// end, so an unbounded range is closed just past the last key present.
func unboundedRangeEnd(r pebble.Reader, start []byte) (end []byte, err error) {
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: start})
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := iter.Close(); err == nil {
			err = closeErr
		}
	}()
	if !iter.Last() {
		return nil, iter.Error()
	}
	return append(append([]byte(nil), iter.Key()...), 0x00), nil
}

// readable returns the *SealedError a sealed barrier gives, before a read
// touches the database, and nil when the store has no seal watch or its
// barrier is unsealed. An open store keeps its memtables and block cache in
// plaintext, so without the check a sealed barrier would still serve reads
// from memory; the refusal matches the one a reopen under the sealed barrier
// gives.
// A view Admitted made checks its admission instead (see Admission.Readable).
func (s *PebbleStorage) readable() error {
	if s.adm != nil && s.adm.watch() == s.seals {
		return s.adm.Readable()
	}
	return s.seals.Readable()
}

// sealedIterator is the iterator a read on a sealed store returns: invalid
// everywhere, reporting the barrier's *SealedError from Error.
type sealedIterator struct {
	storage.Iterator
	err error
}

// Error reports the sealed barrier.
func (it *sealedIterator) Error() error { return it.err }

// CompareAndSwap implements storage.GuardedStorage. The read, compare and
// write run under the exclusive casMu, so concurrent swaps on a key serialise
// and no Set, Delete or batch commit interleaves between compare and write.
func (s *PebbleStorage) CompareAndSwap(ctx context.Context, key, expected, next []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return false, &storage.ClosedError{}
	}
	if len(key) == 0 {
		return false, storage.ErrEmptyKey
	}

	s.casMu.Lock()
	defer s.casMu.Unlock()
	s.writeSem <- struct{}{}
	defer func() { <-s.writeSem }()

	// The outcome of the compare tells the caller whether the stored value
	// equals expected, so the seal lease is taken before the read, once
	// this CAS holds casMu, and held across the read, the compare and the
	// write: a CAS that waited on casMu while the gate closed is refused
	// whatever the store holds.
	adm, err := s.admit()
	if err != nil {
		return false, err
	}
	defer adm.Done()

	value, closer, err := s.db.Get(key)
	var matches bool
	var closeErr error
	if err == nil {
		matches = bytes.Equal(value, expected)
		closeErr = closer.Close()
	}
	// The barrier may have sealed while the read ran: neither the compare's
	// outcome nor a write admitted before the read goes past the seal.
	if sealErr := s.admittedAfterRead(adm); sealErr != nil {
		return false, sealErr
	}
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, &storage.OpError{Op: "compare-and-swap", Err: err}
	}
	if closeErr != nil {
		return false, &storage.OpError{Op: "compare-and-swap", Err: closeErr}
	}
	if !matches {
		return false, nil
	}

	if err := s.writeAdmitted(s.config.SyncWrites, func(o *pebble.WriteOptions) error {
		return s.db.Set(key, next, o)
	}); err != nil {
		return false, &storage.OpError{Op: "compare-and-swap", Err: err}
	}
	return true, nil
}

// List returns all keys matching the given prefix. An empty or nil prefix
// returns all keys. Uses a PebbleDB prefix iterator bounded by the computed
// upper key for efficient range scanning.
func (s *PebbleStorage) List(prefix []byte) ([][]byte, error) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return nil, &storage.ClosedError{}
	}
	if err := s.readable(); err != nil {
		return nil, err
	}

	s.beforeReadWait()
	s.readSem <- struct{}{}
	defer func() { <-s.readSem }()
	// The seal may have closed while the list waited for its slot.
	if err := s.readable(); err != nil {
		return nil, err
	}

	iterOpts := &pebble.IterOptions{}
	if len(prefix) > 0 {
		iterOpts.LowerBound = prefix
		upper := make([]byte, len(prefix))
		copy(upper, prefix)
		for i := len(upper) - 1; i >= 0; i-- {
			if upper[i] < 0xff {
				upper[i]++
				upper = upper[:i+1]
				iterOpts.UpperBound = upper
				break
			}
		}
	}

	iter, err := s.db.NewIter(iterOpts)
	if err != nil {
		return nil, &storage.OpError{Op: "list", Err: err}
	}
	defer func() { _ = iter.Close() }()

	var keys [][]byte
	for iter.First(); iter.Valid(); iter.Next() {
		if len(prefix) > 0 && !bytes.HasPrefix(iter.Key(), prefix) {
			break
		}
		// Each step re-checks the seal: a list the seal closes under stops
		// there and returns none of the keys it read.
		s.beforeListStep()
		if err := s.readable(); err != nil {
			for _, k := range keys {
				clear(k)
			}
			return nil, err
		}
		cp := make([]byte, len(iter.Key()))
		copy(cp, iter.Key())
		keys = append(keys, cp)
	}
	iterErr := iter.Error()
	// A list that straddles the seal returns none of the keys it read.
	if err := s.sealedAfterRead(keys...); err != nil {
		return nil, err
	}
	if iterErr != nil {
		return nil, &storage.OpError{Op: "list", Err: iterErr}
	}
	return keys, nil
}

// Exists reports whether the given key exists in storage. Returns false
// without error when the key is not found.
func (s *PebbleStorage) Exists(key []byte) (bool, error) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return false, &storage.ClosedError{}
	}
	if len(key) == 0 {
		return false, storage.ErrEmptyKey
	}
	if err := s.readable(); err != nil {
		return false, err
	}

	s.beforeReadWait()
	s.readSem <- struct{}{}
	defer func() { <-s.readSem }()
	// The seal may have closed while the check waited for its slot.
	if err := s.readable(); err != nil {
		return false, err
	}

	_, closer, err := s.db.Get(key)
	if err == nil {
		_ = closer.Close()
	}
	// A check that straddles the seal does not say whether the key exists.
	if sealErr := s.sealedAfterRead(); sealErr != nil {
		return false, sealErr
	}
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, &storage.OpError{Op: "exists", Err: err}
	}
	return true, nil
}

// Batch creates a new write batch for atomic multi-key operations. On a
// closed store it returns a batch that reports the closure from every method
// rather than one wired to a dead DB: pebble.DB.NewIndexedBatch succeeds after
// Close and the panic then lands in Commit or Get, several frames from the
// mistake. That is the shape go-qrdb#371 was reported as — the MVCC engine's
// apply path is batch-then-commit, so its Put panicked out of Commit.
func (s *PebbleStorage) Batch() storage.Batch {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return storage.NewClosedBatch()
	}
	// The first batch a view of a live admission opens is the admitted
	// operation's own commit, which the admission covers past a gate close;
	// it writes through a view marked so. Every other batch commits as a
	// public write does.
	if a := s.adm; a.watch() == s.seals && a.claimCommit() {
		return newBatch(&PebbleStorage{pebbleCore: s.pebbleCore, adm: a, commits: true})
	}
	return newBatch(s)
}

// NewIterator creates an iterator for scanning key ranges.
// A nil opts creates an unbounded forward iterator. On a closed store the
// returned iterator is invalid and reports ErrStorageClosed from Error().
func (s *PebbleStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return storage.NewClosedIterator()
	}
	if err := s.readable(); err != nil {
		return &sealedIterator{Iterator: storage.NewClosedIterator(), err: err}
	}
	return newIterator(s.db, opts, s)
}

// Snapshot creates a point-in-time snapshot for consistent reads.
func (s *PebbleStorage) Snapshot() (storage.Snapshot, error) {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return nil, &storage.ClosedError{}
	}
	// Taking a snapshot serves no data, and every read through it is
	// refused from the moment the gate closes, so a seal's drain lets work
	// that publishes a read view after its commit take one; a sealed
	// barrier refuses it.
	if err := s.readable(); err != nil {
		return nil, err
	}
	return newSnapshot(s, s.db.NewSnapshot()), nil
}

// Close releases all resources held by the storage. Subsequent operations
// return ClosedError. Calling Close on an already-closed storage is a no-op.
//
// It waits for every in-flight operation to leave the gate before releasing
// the DB, so an operation that has already passed its closed check always
// completes against a live DB.
//
// An iterator its holder keeps open across Close (a hub replay) is not waited
// for: Close waits only for an iterator call in progress, then closes the
// iterator itself before the DB, and the holder's later calls report
// *storage.ClosedError (Error) and its Close is a no-op.
//
// The closed flag is set BEFORE db.Close and is never rolled back if db.Close
// reports an error: PebbleDB closes the database regardless and returns the
// leaked-handle report as a value, so the store really is closed either way.
func (s *PebbleStorage) Close() error {
	s.gate.Lock()
	defer s.gate.Unlock()

	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	s.releaseIterators()
	s.seals.Close()
	if err := s.db.Close(); err != nil {
		return &storage.OpError{Op: "close", Err: err}
	}
	return nil
}

// track registers it, a new iterator over the database, so Close can
// release it. The caller holds the gate shared and has seen the store open,
// so Close has not yet run releaseIterators. A nil store (an iterator with
// no seal check) tracks nothing.
func (s *PebbleStorage) track(it *pebbleIterator) *pebbleIterator {
	if s == nil {
		return it
	}
	s.itersMu.Lock()
	defer s.itersMu.Unlock()
	if s.iters == nil {
		s.iters = make(map[*pebbleIterator]struct{})
	}
	s.iters[it] = struct{}{}
	return it
}

// forget drops it, an iterator its holder is closing, from the open set.
// The caller holds the gate shared.
func (s *PebbleStorage) forget(it *pebbleIterator) {
	if s == nil {
		return
	}
	s.itersMu.Lock()
	defer s.itersMu.Unlock()
	delete(s.iters, it)
}

// releaseIterators closes every iterator still open over the database and
// marks it released, so its holder's later calls report
// *storage.ClosedError instead of touching a closed database. Close calls it
// with the gate held exclusive, so no iterator method is inside a call: each
// holds the gate shared across its use of the Pebble iterator. An error the
// Pebble iterator had accumulated is the iterator's own, not the store's: it
// is recorded on the iterator (unless an earlier one is) so the holder's
// Error still reports it after the release; the close result adds nothing.
func (s *PebbleStorage) releaseIterators() {
	s.itersMu.Lock()
	defer s.itersMu.Unlock()
	for it := range s.iters {
		it.released = true
		if err := it.iter.Error(); err != nil {
			it.recordErr(err)
		}
		_ = it.iter.Close()
	}
	s.iters = nil
}

// Compact triggers a manual compaction over the given key range [start, end].
// Pass nil for both to compact the entire database.
func (s *PebbleStorage) Compact(start, end []byte) error {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return &storage.ClosedError{}
	}
	// A compaction flushes an overlapping memtable first, rotating the WAL.
	if s.seals != nil {
		adm, err := s.seals.Admit()
		if err != nil {
			return &storage.OpError{Op: "compact", Err: err}
		}
		defer adm.Done()
	}
	if err := s.db.Compact(context.Background(), start, end, true); err != nil {
		return &storage.OpError{Op: "compact", Err: err}
	}
	return nil
}

// Flush forces a flush of all memtables to sstables on disk.
func (s *PebbleStorage) Flush() error {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return &storage.ClosedError{}
	}
	flush := s.db.Flush
	if s.seals != nil {
		flush = func() error { return s.seals.Flush(s.db) }
	}
	if err := flush(); err != nil {
		return &storage.OpError{Op: "flush", Err: err}
	}
	return nil
}

// Sync implements storage.Syncer: every write committed before it is on
// stable storage when it returns, whatever SyncWrites says. With the WAL on
// it syncs the WAL (an empty synced LogData record); with the WAL off there
// is no log to sync, so it flushes the memtables to sstables instead. The
// mode is the database's own: Config.DisableWAL for a store opened by New,
// and for a store over a database opened elsewhere, the database's refusal
// of the synced record.
func (s *PebbleStorage) Sync() error {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return &storage.ClosedError{}
	}
	if !s.config.DisableWAL && !s.walOff.Load() {
		err := s.durably(true, func(o *pebble.WriteOptions) error {
			return s.db.LogData(nil, o)
		})
		if err == nil {
			return nil
		}
		if err.Error() != errWALDisabled {
			return &storage.OpError{Op: "sync", Err: err}
		}
		s.walOff.Store(true)
	}
	flush := s.db.Flush
	if s.seals != nil {
		flush = func() error { return s.seals.Flush(s.db) }
	}
	if err := flush(); err != nil {
		return &storage.OpError{Op: "sync", Err: err}
	}
	return nil
}

// Metrics returns the PebbleDB metrics snapshot for observability. It returns
// nil on a closed store: the metrics belong to a DB that no longer exists, and
// a zero-valued snapshot would be indistinguishable from a genuinely idle one.
func (s *PebbleStorage) Metrics() *pebble.Metrics {
	s.gate.RLock()
	defer s.gate.RUnlock()
	if s.closed.Load() {
		return nil
	}
	return s.db.Metrics()
}

// OnDisk reports whether this store is evidence of durable storage: it was
// opened by New on a data directory over a file system that is not
// pebble's in-memory one. A store wrapped by NewFromDB is not: the database
// it wraps may live on vfs.NewMem, and nothing it holds survives a restart.
// A nil store reports false.
func (s *PebbleStorage) OnDisk() bool {
	if s == nil || s.pebbleCore == nil || s.config == nil || s.config.DataDir == "" {
		return false
	}
	_, inMemory := s.config.FS.(*vfs.MemFS)
	return !inMemory
}
