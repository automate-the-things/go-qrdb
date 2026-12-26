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

package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/importstage"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexbatch"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	qrdbkv "github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statedigest"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// pebbleUpdateHandler processes a single decoded command within a PebbleDB
// batch. It receives the store, the batch, and the command payload. It
// returns the result, any watch notifications, and an error.
type pebbleUpdateHandler func(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error)

// pebbleNotification captures a single change event for delivery to the
// watch hub after the PebbleDB batch is committed.
type pebbleNotification struct {
	eventType watch.EventType
	key       []byte
	kv        *qrdbkv.KeyValue
	prevKv    *qrdbkv.KeyValue
}

// PebbleStateMachine implements sm.DiskStateMachine backed by PebbleDB. It provides
// persistent key-value storage with crash recovery, prefix-based listing via
// native PebbleDB iterators, and point-in-time snapshots.
//
// When configured with optional components (lessor, indexes, time-series,
// watch hub), PebbleStateMachine supports the full extended protocol including
// batch operations, compare-and-swap transactions, lease management,
// secondary indexes, and time-series storage -- all with direct-to-disk
// durability and without MVCC versioning overhead.
//
// Thread safety: PebbleDB handles its own internal synchronization. Lookup
// may be called concurrently with Update as required by the DiskStateMachine
// contract.
type PebbleStateMachine struct {
	mu    sync.RWMutex
	db    *pebble.DB
	seals *pebbleStorage.SealWatch
	// saves counts the SaveSnapshot calls and state digest scans reading a
	// snapshot outside s.mu. A save joins under s.mu read-held while its database is open; Close,
	// holding s.mu for writing, waits for it to reach zero before it
	// closes the database.
	saves sync.WaitGroup
	dir   string
	opts  *pebble.Options

	// hub delivers watch notifications after committed batches.
	hub *watch.Hub

	// lessor manages lease lifecycle. Nil if leases are not enabled.
	lessor *lease.Lessor

	// logs is the in-memory authority for the state machine's verifiable
	// logs (protocol.OpVerifiableLog), and auditChain its audit instance
	// (protocol.OpAuditAppend). Both are nil if no registry is attached,
	// exactly as a nil lessor means leases are not enabled.
	logs       *vlog.Chain
	auditChain *audit.Chain
	// auditGetFault, when set, fails an audit append's log-table read: a
	// test-only fault injection, nil in production.
	auditGetFault func(key []byte) error

	// indexes holds registered secondary indexes by name.
	indexes map[string]index.Index

	// indexOwners holds the owner recorded for each index by name
	// (index.IndexConfig.Owner, go-qrdb#426). An absent entry is the empty
	// owner, the explicit index API.
	indexOwners map[string]string

	// indexFields holds the JSON field name each index was created for, by
	// index name. Required to maintain the index on every subsequent write.
	indexFields map[string]string

	// indexScopes holds the key scope each index is maintained under, by
	// index name (engine.ComposeIndexScope). A nil/absent entry is the
	// unscoped index: every key in this state machine is in scope.
	indexScopes map[string][]byte

	// indexValueTypes holds the term encoding each index was built with, by
	// index name (engine.IndexCreateValueType).
	indexValueTypes map[string]index.IndexValueType

	// indexConfigs holds the definition each index was built from, by index
	// name, so an encoding-only rebuild keeps it (indexdef.RebuildOptions).
	indexConfigs map[string]index.IndexConfig

	// indexKeyOrderRecord marks, by index name, each index the last create
	// carrying protocol.IndexCreateOptions.KeyOrderRecord built: a later
	// create of that form over a marked index of its definition and
	// encoding changes nothing, and one over an unmarked index rebuilds and
	// records it. A create without the flag clears the mark. A restored
	// index takes the mark from its catalog record.
	indexKeyOrderRecord map[string]bool

	// indexUniqueStrict marks, by index name, each unique value-ordered text
	// index the last create carrying protocol.IndexCreateOptions.UniqueStrict
	// built: that create refused duplicates, so the index holds an entry for
	// every record in its scope. A revised create without the flag skips a
	// duplicate its backfill meets, so the first strict create over an
	// unmarked index of its definition and encoding checks the records and
	// rebuilds it, refusing on a duplicate, rather than adopting it. Any other
	// rebuild clears the mark. A restored index takes the mark from its
	// catalog record.
	indexUniqueStrict map[string]bool

	// batchBound holds, by index name, the indexes a create bound to the
	// running Update's apply batch (indexbatch.Bind), with the store-bound
	// instance each is returned to when the Update commits; a failed Update
	// restores the index each bound name served before it (unbindIndexes).
	batchBound map[string]boundIndex
	// updatePriors records, by name, the in-memory definition each index
	// stood at before the running Update first changed it (notePrior): a
	// drop, or the first bind of a create. nil marks a name that served no
	// index. A failed Update restores each bound name from it
	// (unbindIndexes); it is cleared when the Update ends.
	updatePriors map[string]*priorIndex
	// indexRestoreErr is set when a failed Update could not serve an index
	// again under its prior definition (restorePriorIndex): the in-memory
	// index set no longer matches committed storage, so every later Update
	// is refused with it until the store is reopened and restoreIndexes
	// rebuilds the set from storage.
	indexRestoreErr error

	// revisedRebuilds holds, for the running Update, the name of each index
	// an entry of it creates by the value-ordered path of the revised form
	// (bindRevisedRebuilds), so the index writes of the entries before that
	// create are staged in the apply batch it commits atomically
	// (go-qrdb#2677).
	revisedRebuilds map[string]bool

	// strictCleared holds, for the running Update, the name of each index
	// whose strict mark a write that does not maintain indexes cleared
	// (dropStrictMarks): a failed Update marks it again (unbindIndexes).
	strictCleared map[string]bool

	// ts is the time-series storage engine. Nil if not configured.
	ts *timeseries.Storage
	// reader is the database's storage view, built once by Open and
	// cleared by Close; reads take its Admitted view under their admission.
	reader *pebbleStorage.PebbleStorage
	// applying is reader's view under the admission of the update in
	// progress, set by Update for its duration (s.mu held for writing) and
	// nil otherwise: the update's handlers read and stage through it, so
	// none takes a second admission a gate close could refuse mid-update.
	applying *pebbleStorage.PebbleStorage

	// enableTimeSeries indicates that a time-series storage engine
	// should be created in Open() using the same PebbleDB instance.
	enableTimeSeries bool

	// updateHandlers maps op codes to their update handlers for O(1) dispatch.
	updateHandlers map[byte]pebbleUpdateHandler
}

// NewPebbleStateMachine creates a new PebbleStateMachine with the given PebbleDB options.
// If opts is nil, default options are used. The store must be opened via
// Open() before use.
func NewPebbleStateMachine(opts *pebble.Options) *PebbleStateMachine {
	if opts == nil {
		opts = &pebble.Options{}
	}
	s := &PebbleStateMachine{
		opts:        opts,
		indexes:     make(map[string]index.Index),
		indexOwners: make(map[string]string),
		indexFields: make(map[string]string),
		indexScopes: make(map[string][]byte),

		indexValueTypes: make(map[string]index.IndexValueType),
		indexConfigs:    make(map[string]index.IndexConfig),

		indexKeyOrderRecord: make(map[string]bool),
		indexUniqueStrict:   make(map[string]bool),
	}
	s.updateHandlers = s.buildUpdateHandlers()
	return s
}

// buildUpdateHandlers constructs the map-based dispatch table for all
// supported opcodes. Base KV opcodes (1-3) and extended protocol opcodes
// (10+) are registered here for O(1) lookup during Update.
func (s *PebbleStateMachine) buildUpdateHandlers() map[byte]pebbleUpdateHandler {
	handlers := map[byte]pebbleUpdateHandler{
		// Base KV operations.
		kv.OpPut:         pebbleHandlePut,
		kv.OpGet:         pebbleHandleGet,
		kv.OpDelete:      pebbleHandleDelete,
		kv.OpPutIfAbsent: pebbleHandlePutIfAbsent,

		// MVCC-compatible Put/Delete (same semantics, no revision tracking).
		protocol.OpMVCCPut:         pebbleHandleMVCCPut,
		protocol.OpMVCCPutIfAbsent: pebbleHandleMVCCPutIfAbsent,
		protocol.OpMVCCDelete:      pebbleHandleMVCCDelete,
		protocol.OpDeleteRange:     pebbleHandleDeleteRange,

		// Batch and transaction operations.
		protocol.OpBatch:            pebbleHandleBatch,
		protocol.OpTransaction:      pebbleHandleTransaction,
		protocol.OpCompareAndDelete: pebbleHandleCompareAndDelete,
		protocol.OpCompareAndSwap:   pebbleHandleCompareAndSwap,
		protocol.OpGuarded:          pebbleHandleGuarded,

		// Chunked import session staging (go-qrdb#576): a reserved,
		// lease-bound raw keyspace (pkg/importstage), never through the
		// base KV Put path above -- see pebbleHandleImportStage.
		protocol.OpImportStage: pebbleHandleImportStage,

		// Lease operations.
		protocol.OpLeaseGrant:      pebbleHandleLeaseGrant,
		protocol.OpLeaseRevoke:     pebbleHandleLeaseRevoke,
		protocol.OpLeaseKeepAlive:  pebbleHandleLeaseKeepAlive,
		protocol.OpLeaseCheckpoint: pebbleHandleLeaseCheckpoint,

		// Replicated audit chain (append and retention prune, one opcode,
		// two sub-types -- see protocol.OpAuditAppend).
		protocol.OpAuditAppend:   s.pebbleHandleAuditAppend,
		protocol.OpVerifiableLog: s.pebbleHandleVerifiableLog,

		// Index operations.
		protocol.OpIndexCreate: s.pebbleHandleIndexCreate,
		protocol.OpIndexDrop:   s.pebbleHandleIndexDrop,

		// Time-series operations.
		protocol.OpTSWrite:        s.pebbleHandleTSWrite,
		protocol.OpTSWriteBatch:   s.pebbleHandleTSWriteBatch,
		protocol.OpTSWritePoint:   s.pebbleHandleTSWritePoint,
		protocol.OpTSDeleteSeries: s.pebbleHandleTSDeleteSeries,
		protocol.OpTSSetRetention: s.pebbleHandleTSSetRetention,
	}
	// The rolling-upgrade matrix's synthetic N+1 command: present only in
	// qrdb_upgrade_probe builds (upgrade_probe.go).
	maps.Copy(handlers, upgradeProbeHandlers())
	return handlers
}

// dispatch applies one complete, non-empty command into batch through the
// handler table. It is the single dispatch point for both a log entry and the
// inner command of an OpGuarded entry, so the two can never disagree about
// which opcodes exist or how their payloads are framed.
func (s *PebbleStateMachine) dispatch(batch *pebble.Batch, cmd []byte) (sm.Result, []pebbleNotification, error) {
	op := cmd[0]
	handler, ok := s.updateHandlers[op]
	if !ok {
		return sm.Result{}, nil, &protocol.UnknownOpError{Op: op}
	}
	// Base KV handlers decode through kv.DecodeCommand and therefore need the
	// full command including its op byte; extended protocol handlers take the
	// payload with the op byte stripped. The split is by decoder, not by
	// numeric range: kv.OpPutIfAbsent sorts above kv.OpDelete but is still a
	// base KV command.
	payload := cmd
	if !isBaseKVOp(op) {
		payload = cmd[1:]
	}
	return handler(s, batch, payload)
}

// pebbleHandleGuarded applies an OpGuarded entry: the guard is read through
// the indexed batch -- the read pebbleHandleCompareAndSwap uses, which sees
// the writes of earlier entries in the same Update -- and the inner command
// is applied through dispatch only when every compare holds. A refused guard
// is a successful application that changes nothing (see protocol.OpGuarded).
func pebbleHandleGuarded(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	compares, inner, err := protocol.DecodeGuarded(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	// Checked BEFORE the guard is evaluated, and as a REFUSAL rather than
	// through the GuardReader below: a reserved key reaching the reader
	// would surface as *protocol.GuardReadError only on a genuine storage
	// fault, which halts apply -- the wrong answer for a condition every
	// replica reaches identically from the same committed command. A
	// compare's result is also observable to the proposer (whether it held
	// at all), so letting one evaluate against a reserved key would make an
	// ordinary guarded write an extraction oracle over state no caller may
	// read directly.
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(compares)...); refused {
		return res, nil, nil
	}
	refusedKey, ok, err := protocol.EvaluateGuard(compares, func(key []byte) ([]byte, error) {
		val, gerr := s.getKeyInBatch(batch, key)
		if gerr != nil {
			var notFound *kv.KeyNotFoundError
			if errors.As(gerr, &notFound) {
				return nil, nil
			}
			return nil, gerr
		}
		return val, nil
	})
	if err != nil {
		return sm.Result{}, nil, err
	}
	if !ok {
		return sm.Result{Data: protocol.EncodeGuardRefusal(refusedKey)}, nil, nil
	}
	return s.dispatch(batch, inner)
}

// SetWatchHub attaches a watch hub to the store. When set, the store
// emits watch notifications after each committed batch. Must be called
// before the store is opened.
func (s *PebbleStateMachine) SetWatchHub(hub *watch.Hub) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hub = hub
}

// SetLessor attaches a lessor to the store. When set, lease
// grant/revoke/keep-alive commands are processed. Must be called
// before the store is opened.
func (s *PebbleStateMachine) SetLessor(lr *lease.Lessor) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lessor = lr
}

// Lessor returns the attached lessor. Returns nil if no lessor is set.
func (s *PebbleStateMachine) Lessor() *lease.Lessor {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lessor
}

// SetLogs attaches the state machine's log registry to the store: the named
// verifiable logs protocol.OpVerifiableLog applies to and the audit instance
// protocol.OpAuditAppend applies to. Must be called before the store is
// opened.
func (s *PebbleStateMachine) SetLogs(l *vlog.Chain) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logs = l
	s.auditChain = audit.ChainOn(l)
}

// Logs returns the attached log registry. Returns nil if none is set.
func (s *PebbleStateMachine) Logs() *vlog.Chain {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.logs
}

// AuditChain returns the audit instance of the attached log registry.
// Returns nil if none is set.
func (s *PebbleStateMachine) AuditChain() *audit.Chain {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.auditChain
}

// SetTimeSeries attaches a time-series storage engine to the store.
// Must be called before the store is opened.
func (s *PebbleStateMachine) SetTimeSeries(ts *timeseries.Storage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ts = ts
}

// tsStage runs a time-series mutation fn against a storage.Batch that
// stages into batch, Update's own batch, through the reader Update admitted
// (s.applying): the mutation commits with the entry that carries it, under
// the one admission spanning the update, so a gate close after Update
// admitted cannot refuse it on its own and leave lastApplied past a write
// never applied. A failure that is a refusal on the request's merits, with
// nothing staged, is returned as is; a storage failure, or any failure after
// part of the mutation was staged (staged writes cannot be withdrawn from the
// shared batch), is returned as a *tsApplyFaultError, which the handler turns
// into an apply error that discards the whole update.
func (s *PebbleStateMachine) tsStage(batch *pebble.Batch, fn func(storage.Batch) error) error {
	staged := s.applyReader().Stage(batch)
	defer func() { _ = staged.Close() }()
	before := batch.Count()
	err := fn(staged)
	if err == nil {
		return nil
	}
	if batch.Count() != before || tsStorageFailure(err) {
		return &tsApplyFaultError{Err: err}
	}
	return err
}

// tsApplyFaultError is a time-series mutation failure tsStage cannot answer as a
// result: a storage failure, or a failure after part of the mutation was
// staged into the update's batch.
type tsApplyFaultError struct {
	Err error
}

func (e *tsApplyFaultError) Error() string { return "time-series apply: " + e.Err.Error() }

func (e *tsApplyFaultError) Unwrap() error { return e.Err }

// tsStorageFailure reports whether err, a time-series mutation's failure,
// came from storage (a read or write of the batch, or the barrier's seal)
// rather than from the request's merits.
func tsStorageFailure(err error) bool {
	var (
		sealed   *pebbleStorage.SealedError
		batchErr *storage.BatchError
		readErr  *timeseries.ReadError
		writeErr *timeseries.WriteError
	)
	return errors.As(err, &sealed) || errors.As(err, &batchErr) ||
		errors.As(err, &readErr) || errors.As(err, &writeErr)
}

// applyReader is the storage view an update's handlers read through: the
// reader Update admitted while an update runs, else the public reader.
func (s *PebbleStateMachine) applyReader() *pebbleStorage.PebbleStorage {
	if s.applying != nil {
		return s.applying
	}
	return s.reader
}

// commitPebbleBatch commits an Update's batch. It is a variable so a test
// can fail a commit made after the gate has closed.
var commitPebbleBatch = func(b *pebble.Batch) error { return b.Commit(pebble.Sync) }

// lookupAdmittedHook, when set by a test, runs in PebbleStateMachine.Lookup
// right after the lookup is admitted and before it reads. Nil in production.
var lookupAdmittedHook func()

// updateAdmittedHook, when set by a test, runs in PebbleStateMachine.Update
// right after the update is admitted and before it stages anything. Nil in
// production.
var updateAdmittedHook func()

// admit takes w's quiesce lease and returns its release; a nil watch admits
// unconditionally. A caller that holds the lease across several writes, as
// snapshot recovery does from its delete through its replacement commit,
// writes directly inside it rather than through leased, which would admit
// again.
func admit(w *pebbleStorage.SealWatch) (func(), error) {
	adm, err := w.Admit()
	if err != nil {
		return nil, err
	}
	return adm.Done, nil
}

// sealedSnapshot is the snapshot context PrepareSnapshot hands to
// SaveSnapshot: the Pebble snapshot paired with the seal watch of the store it
// was taken from, read together under s.mu. SaveSnapshot leases that watch,
// never the one a later Close and reopen installed, so a save never holds one
// store's seal drain while it reads another store, and a snapshot taken
// before a seal refuses its reads after it (#1798).
type sealedSnapshot struct {
	db    *pebble.DB
	snap  *pebble.Snapshot
	seals *pebbleStorage.SealWatch
}

// newSealedSnapshot admits a read on seals and, admitted, takes a snapshot
// of db paired with seals. The caller holds s.mu, so db and seals are the
// one store's pair.
func newSealedSnapshot(db *pebble.DB, seals *pebbleStorage.SealWatch) (*sealedSnapshot, error) {
	release, err := admit(seals)
	if err != nil {
		return nil, err
	}
	defer release()
	return &sealedSnapshot{db: db, snap: db.NewSnapshot(), seals: seals}, nil
}

// openSealedSnapshot takes snapshotCtx as a *sealedSnapshot of the open
// database current and admits a read on its store's seal watch. The caller
// holds s.mu for reading, so current is the open database. A snapshot of a
// database since closed is refused (its store is gone), and a sealed or
// sealing barrier refuses the read. It returns the snapshot and the release
// of the admission; the caller defers both the release and the snapshot's
// Close. On an error the snapshot is already closed.
func openSealedSnapshot(snapshotCtx interface{}, current *pebble.DB) (*sealedSnapshot, func(), error) {
	ss, ok := snapshotCtx.(*sealedSnapshot)
	if !ok || ss == nil || ss.snap == nil {
		return nil, nil, &SnapshotError{Op: "save", Err: &InvalidQueryError{Reason: "invalid snapshot context type"}}
	}
	if current == nil || ss.db != current {
		_ = ss.snap.Close()
		return nil, nil, &SnapshotError{Op: "save", Err: &NotOpenError{}}
	}
	release, err := admit(ss.seals)
	if err != nil {
		_ = ss.snap.Close()
		return nil, nil, err
	}
	return ss, release, nil
}

// recoverClearedHook, when set by a test, runs after snapshot recovery has
// cleared the old data and before it commits the replacement.
var recoverClearedHook func()

// tsRefusalResult answers a time-series write that tsStage refused: a
// metric-cap refusal carries its typed encoding, any other refusal the
// generic one, and a *tsApplyFaultError is an apply error (tsFailure).
func tsRefusalResult(err error) (sm.Result, []pebbleNotification, error) {
	return tsFailure(err, func(err error) sm.Result {
		if refusal, ok := engine.MetricLimitResult(err); ok {
			return refusal
		}
		return statemachine.RefusalResult(err)
	})
}

// tsFailure answers a time-series mutation's failure from tsStage: a
// *tsApplyFaultError is an apply error that discards the update, so lastApplied
// never passes a mutation that was not applied; any other failure is the
// refusal result refuse encodes.
func tsFailure(err error, refuse func(error) sm.Result) (sm.Result, []pebbleNotification, error) {
	var fault *tsApplyFaultError
	if errors.As(err, &fault) {
		return sm.Result{}, nil, &WriteError{Err: fault.Err}
	}
	return refuse(err), nil, nil
}

// SetTimeSeriesEnabled instructs the PebbleStateMachine to create a
// time-series storage engine when the database is opened. Must be
// called before Open().
func (s *PebbleStateMachine) SetTimeSeriesEnabled(enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enableTimeSeries = enabled
}

// TimeSeries returns the attached time-series storage. Returns nil if
// not configured.
func (s *PebbleStateMachine) TimeSeries() *timeseries.Storage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ts
}

// Open initializes the PebbleDB database at the given directory and returns
// the last applied Raft log index for crash recovery. Returns 0 for a fresh
// database.
func (s *PebbleStateMachine) Open(_ context.Context, initialDir string, _ <-chan struct{}) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	db, seals, err := openPebble(initialDir, s.opts)
	if err != nil {
		return 0, &OpenError{Dir: initialDir, Err: err}
	}
	s.db = db
	s.seals = seals
	s.dir = initialDir
	// One reader serves every admitted read of this database: Lookup and
	// the restores take their admitted view of it rather than wrapping the
	// database afresh for each read.
	s.reader = pebbleStorage.NewFromDB(db, true, pebbleStorage.WithSealWatch(seals))

	// Create time-series storage if enabled. Uses the same PebbleDB
	// instance so that TS data shares the same durability guarantees.
	if s.enableTimeSeries && s.ts == nil {
		ts, tsErr := timeseries.New(pebbleStorage.NewFromDB(db, true, pebbleSyncs(initialDir), pebbleStorage.WithSealWatch(seals)))
		if tsErr != nil {
			seals.Close()
			_ = db.Close()
			s.db = nil
			s.reader = nil
			return 0, &OpenError{Dir: initialDir, Err: tsErr}
		}
		s.ts = ts
	}

	lastApplied, err := s.readLastApplied()
	if err != nil {
		s.seals.Close()
		_ = s.db.Close()
		s.db = nil
		s.ts = nil
		s.reader = nil
		return 0, &ReadError{Key: metaKeyLastApplied, Err: err}
	}

	// A disk state machine resumes from lastApplied rather than replaying the
	// log, so the lessor's state has to come back from the lease table this
	// database already holds.
	if err := s.restoreLessor(nil); err != nil {
		s.seals.Close()
		_ = s.db.Close()
		s.db = nil
		s.ts = nil
		s.reader = nil
		return 0, &OpenError{Dir: initialDir, Err: err}
	}

	// The replicated audit chain's head is kept in memory exactly like the
	// lessor's state, and for the same reason: a disk state machine resumes
	// from lastApplied rather than replaying the log.
	if err := s.restoreAuditChain(nil); err != nil {
		s.seals.Close()
		_ = s.db.Close()
		s.db = nil
		s.ts = nil
		s.reader = nil
		return 0, &OpenError{Dir: initialDir, Err: err}
	}

	// The index definitions the catalog records come back the same way: a
	// value-ordered index is read in the encoding its entries were written
	// in, not lost until it is created again (go-qrdb#2601).
	if err := s.restoreIndexes(); err != nil {
		s.seals.Close()
		_ = s.db.Close()
		s.db = nil
		s.ts = nil
		s.reader = nil
		return 0, &OpenError{Dir: initialDir, Err: err}
	}
	// The index set is now the one committed storage defines, which is what
	// a failed restore refused Updates until (unbindIndexes): a reopen of the
	// same instance serves Updates again, as a fresh instance would.
	s.indexRestoreErr = nil

	return lastApplied, nil
}

// restoreLessor rebuilds the attached lessor, if any, from the lease table
// persisted in the database, reading for adm when it is not nil (a
// recovery's reload, which a seal's drain waits for). The CALLER MUST HOLD
// s.mu for writing.
func (s *PebbleStateMachine) restoreLessor(adm *pebbleStorage.Admission) error {
	if s.lessor == nil {
		return nil
	}
	return s.lessor.Restore(s.reader.Admitted(adm))
}

// restoreLessorAfterFailure restores the lessor after a failed Update. Every
// lessor change an entry makes -- a grant, revoke, keep-alive or checkpoint,
// and the binding a put, delete or lease-detaching write records (bindLease)
// -- is applied in memory as it is staged in the apply batch, and the failed
// Update abandons the batch: the lessor is restored from committed storage
// read for adm, so until the shard stops and a reopen restores every
// in-memory table, the lessor holds the leases and bindings a replica that
// never ran the failed Update holds. It is no promise that the Update can be
// retried on this open store: the failed Update's other in-memory changes
// are not all restored (unbindIndexes), so a failed Update stays fail-stop. A restore that fails is
// recorded in indexRestoreErr, refusing every later Update until a reopen
// restores the lessor. The CALLER MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) restoreLessorAfterFailure(failed bool, adm *pebbleStorage.Admission) error {
	if !failed || s.lessor == nil {
		return nil
	}
	if err := s.restoreLessor(adm); err != nil {
		err = fmt.Errorf("pebble: restore the lease table after a failed Update: %w", err)
		s.indexRestoreErr = errors.Join(s.indexRestoreErr, err)
		return err
	}
	return nil
}

// restoreAuditChain rebuilds the attached replicated audit Chain, if any,
// from the audit table persisted in the database, reading for adm as
// restoreLessor does. The CALLER MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) restoreAuditChain(adm *pebbleStorage.Admission) error {
	if s.auditChain == nil {
		return nil
	}
	return s.auditChain.Restore(s.reader.Admitted(adm))
}

// readLastApplied reads the persisted last applied index from the metadata key.
func (s *PebbleStateMachine) readLastApplied() (uint64, error) {
	release, err := admit(s.seals)
	if err != nil {
		return 0, err
	}
	defer release()
	val, closer, err := s.db.Get([]byte(metaKeyLastApplied))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, nil
		}
		return 0, err
	}
	defer func() { _ = closer.Close() }()

	return decodeLastApplied(val), nil
}

// resyncLogs rebuilds the log registry from committed storage after an
// Update that did not commit: an append staged into the discarded batch has
// already advanced the registry's in-memory head, and a head for entries no
// replica holds must not outlive the failure. When the registry cannot be
// rebuilt either, it returns a *LogsResyncError carrying both errors.
func (s *PebbleStateMachine) resyncLogs(applyErr error, adm *pebbleStorage.Admission) error {
	if err := s.restoreAuditChain(adm); err != nil {
		return &LogsResyncError{ApplyErr: applyErr, RestoreErr: err}
	}
	return applyErr
}

// Update applies committed entries to the PebbleDB store using an atomic
// batch. Each entry is decoded using either the base KV protocol or the
// extended wire protocol and dispatched to the appropriate handler via
// map-based O(1) lookup. The last applied index is persisted in the same
// batch for crash recovery. An Update that does not commit rebuilds the log
// registry before it returns (resyncLogs).
//
// The apply loop stays in this method rather than a helper: it is the seam
// test/buildgates checks for statemachine.ResolveApplyError (go-qrdb#520).
func (s *PebbleStateMachine) Update(_ context.Context, entries []sm.Entry, results []sm.Result) (err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.db == nil {
		return &NotOpenError{}
	}
	if s.indexRestoreErr != nil {
		return fmt.Errorf("pebble: update refused until the store is reopened: %w", s.indexRestoreErr)
	}
	// One admission spans the update, from staging through the commit and
	// a failed commit's resync: a seal refuses the update before anything
	// is staged, or drains until the update has finished, so the resync
	// reads committed storage even after the gate has closed.
	adm, admErr := s.seals.Admit()
	if admErr != nil {
		return &WriteError{Err: admErr}
	}
	defer adm.Done()
	defer func() {
		if err != nil {
			err = s.resyncLogs(err, adm)
		}
	}()
	s.applying = s.reader.Admitted(adm)
	defer func() { s.applying = nil }()
	// Declared after the resync above, so it runs first: the indexes bound
	// to the batch are returned to the store, or, when the Update fails and
	// the batch is abandoned, forgotten until a restart restores them.
	defer func() {
		if rerr := s.unbindIndexes(err != nil); rerr != nil {
			err = errors.Join(err, rerr)
		}
	}()
	// The lessor changes a failed Update made in memory -- a revoke, a grant,
	// a put's binding -- were staged in the abandoned batch alone: the
	// lessor is restored from committed storage, so it matches what a
	// replica that never ran the failed Update holds until the shard stops
	// and a reopen restores the rest (restoreLessorAfterFailure).
	defer func() {
		if rerr := s.restoreLessorAfterFailure(err != nil, adm); rerr != nil {
			err = errors.Join(err, rerr)
		}
	}()
	if updateAdmittedHook != nil {
		updateAdmittedHook()
	}

	// Every update stages its log writes afresh over what is committed; see
	// vlog.Chain.BeginUpdate.
	if s.logs != nil {
		s.logs.BeginUpdate()
	}

	// The batch is INDEXED so that handlers can read their own writes: a
	// conditional put's existence guard and a transaction's value precondition
	// must observe the entries already applied into this same batch. The apply
	// loop packs a timing-dependent number of committed entries into one Update
	// call, so a guard that read committed storage instead would make that
	// packing observable and two replicas that packed the same log differently
	// would reach different states.
	batch := s.db.NewIndexedBatch()
	defer func() { _ = batch.Close() }()
	s.bindRevisedRebuilds(batch, entries)

	var lastIndex uint64
	var notifications []pebbleNotification

	for i, e := range entries {
		if len(e.Cmd) == 0 {
			return &protocol.InvalidCommandError{Reason: "empty command"}
		}

		if s.lessor != nil {
			s.lessor.Applying(e.Index)
		}
		result, notifs, err := s.dispatch(batch, e.Cmd)

		// An opcode this state machine has no handler for is a refusal, not a
		// fault: it is answered in the result payload rather than halting Apply
		// and costing the shard every subsequent linearizable read
		// (go-qrdb#520).
		resolved, stop, applyErr := statemachine.ResolveApplyError(slog.Default(), e.Index, result, err)
		if stop {
			return applyErr
		}
		// #nosec G602 -- the sm.StateMachine Update contract pre-allocates results with len(results) == len(entries), and i ranges over entries.
		results[i] = resolved

		// Notifications from a refused entry are deliberately dropped: it
		// mutated nothing, so there is nothing for a watcher to observe.
		if err == nil && len(notifs) > 0 {
			notifications = append(notifications, notifs...)
		}

		if e.Index > lastIndex {
			lastIndex = e.Index
		}
	}

	// Persist the last applied index in the same atomic batch.
	if lastIndex > 0 {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], lastIndex)
		if err := batch.Set([]byte(metaKeyLastApplied), buf[:], pebble.Sync); err != nil {
			return &WriteError{Err: err}
		}
	}

	if err := s.seals.Check(); err != nil {
		return &WriteError{Err: err}
	}
	if err := commitPebbleBatch(batch); err != nil {
		return &WriteError{Err: err}
	}

	// Deliver watch notifications after the batch is committed.
	if s.hub != nil && len(notifications) > 0 {
		for _, n := range notifications {
			switch n.eventType {
			case watch.EventPut:
				s.hub.NotifyPut(n.key, n.kv, n.prevKv)
			case watch.EventDelete:
				s.hub.NotifyDelete(n.key, n.kv, n.prevKv)
			}
		}
	}

	return nil
}

// Lookup reads state from the PebbleDB store. Supports the following query types:
//   - kv.ListQuery: returns sorted []string of keys matching the prefix
//   - lease.LeaseTimeToLiveQuery: returns *lease.Lease for the given ID
//   - lease.LeasesQuery: returns []*lease.Lease for all active leases
//   - audit.QueryRequest: returns *audit.Page for the confined tenant and filter
//   - audit.VerifyRequest: returns *audit.ChainContinuityReport for the confined tenant
//   - index.IndexQueryRequest: returns []uint64 entity IDs matching the value
//   - index.IndexScanRequest: returns map[string][]uint64 for the range
//   - index.IndexPageRequest: refused with *index.PageUnsupportedError, never answered by a scan
//   - index.IndexListRequest: returns []string of index names
//   - timeseries.TSQueryRequest: returns time-series query results
//   - timeseries.TSAggregateRequest: returns aggregation results
//   - timeseries.TSRichQueryRequest: returns rich query results
//   - timeseries.TSGetRetentionRequest: returns retention policy
//   - timeseries.TSListMetricsRequest: returns []string of metric names
//   - []byte: returns a copy of the value for the given key
//   - string: returns a copy of the value for the given key
func (s *PebbleStateMachine) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	// Every query kind reads the store, so each holds the seal drain for its
	// whole read and a sealed or sealing barrier refuses it before any key is
	// read, present or absent alike (#1798). The seal watch is read under
	// s.mu with the database it guards, so a Close and reopen cannot pair one
	// store's lease with another store's reads.
	s.mu.RLock()
	if s.db == nil {
		s.mu.RUnlock()
		return nil, &NotOpenError{}
	}
	adm, err := s.seals.Admit()
	if err != nil {
		s.mu.RUnlock()
		return nil, err
	}
	defer adm.Done()
	if lookupAdmittedHook != nil {
		lookupAdmittedHook()
	}
	// The audit, verifiable-log and time-series branches read through the lookup's
	// admission, so a gate close during their scan lets the admitted lookup
	// finish in the drain instead of refusing it.
	rd := s.reader.Admitted(adm)

	// The state digest scans a snapshot rather than the live database, so it
	// holds the lock only to open one; the admission above spans its scan.
	// The snapshot is the admitted reader's, so its scan checks the lookup's
	// admission and a sealed barrier refuses it (#1804).
	if _, ok := query.(statedigest.Query); ok {
		snap, err := rd.Snapshot()
		if err != nil {
			s.mu.RUnlock()
			return nil, err
		}
		s.saves.Add(1)
		s.mu.RUnlock()
		defer s.saves.Done()
		defer func() { _ = snap.Close() }()
		return readerStateDigest(snap)
	}
	defer s.mu.RUnlock()

	switch q := query.(type) {
	case kv.ListQuery:
		return listKeysIn(rd, q.Prefix)

	case lease.LeaseTimeToLiveQuery:
		if s.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		// See pkg/engine's MVCCEngine.Lookup (the "mvcc" raft.sm_type's
		// answer to this same query type, against the same Lessor type) for
		// why a miss here is reported as *service.LeaseNotFoundError rather
		// than the generic query error this used to return (go-qrdb#387):
		// no transport's error mapping recognized the latter as a
		// lease-not-found condition, so it never reached a caller as
		// anything but an internal fault. A follower's *lease.StaleTTLError
		// passes through, as it does there.
		l, err := s.lessor.TimeToLive(q.ID)
		if err != nil {
			var nf *lease.NotFoundError
			if errors.As(err, &nf) {
				return nil, &service.LeaseNotFoundError{LeaseID: q.ID}
			}
			return nil, err
		}
		return l, nil

	case lease.LeaseKeepAliveQuery:
		if s.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		l, err := s.lessor.RenewLocal(q.ID)
		if err != nil {
			var nf *lease.NotFoundError
			if errors.As(err, &nf) {
				return nil, &service.LeaseNotFoundError{LeaseID: q.ID}
			}
			return nil, err
		}
		return l, nil

	case lease.LeaseCheckpointNowQuery:
		if s.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		answer, err := s.lessor.RequestCheckpoint()
		if err != nil {
			return nil, err
		}
		return answer, nil

	case lease.LeasesQuery:
		if s.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		return s.lessor.Leases(), nil

	case audit.QueryRequest:
		if s.auditChain == nil {
			return nil, &InvalidQueryError{Reason: "audit chain not configured"}
		}
		return s.auditChain.Query(rd, q.TenantID, q.Filter)

	case audit.VerifyRequest:
		if s.auditChain == nil {
			return nil, &InvalidQueryError{Reason: "audit chain not configured"}
		}
		return s.auditChain.Verify(rd, q.TenantID)

	case vlog.Request:
		if s.logs == nil {
			return nil, &InvalidQueryError{Reason: "log registry not configured"}
		}
		return vlog.ReadSnapshot(rd, q)

	case index.IndexQueryRequest:
		idx, ok := s.indexes[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return idx.Get(q.Value)

	case index.IndexScanRequest:
		idx, ok := s.indexes[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return idx.Scan(q.Start, q.End)

	case index.IndexPageRequest:
		if _, ok := s.indexes[q.IndexName]; !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return nil, &index.PageUnsupportedError{
			IndexName: q.IndexName,
			Reason:    "this state machine does not serve index pages",
		}

	case index.IndexListRequest:
		names := make([]string, 0, len(s.indexes))
		for name := range s.indexes {
			names = append(names, name)
		}
		return names, nil

	case timeseries.TSQueryRequest:
		if s.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return s.ts.View(rd).Query(q.Metric, q.Start, q.End, q.Opts...)

	case timeseries.TSAggregateRequest:
		if s.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return s.ts.View(rd).Aggregate(q.Metric, q.Start, q.End, q.Func, q.Interval)

	case timeseries.TSRichQueryRequest:
		if s.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return s.ts.View(rd).QueryRich(q.Request)

	case timeseries.TSGetRetentionRequest:
		if s.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return s.ts.View(rd).GetRetentionPolicy(q.Metric)

	case timeseries.TSListMetricsRequest:
		if s.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return s.ts.View(rd).ListMetrics(q.Prefix, q.Limit)

	case *statemachine.PrefixQuery:
		return scanPrefixIn(rd, q)

	case service.ImportStageMetaQuery:
		return s.getStagedKey(rd, importstage.MetaKey(q.SessionID))

	case service.ImportStageChunkQuery:
		return s.getStagedKey(rd, importstage.ChunkKey(q.SessionID, q.Seq))

	case service.ImportStageOpenSessionsQuery:
		return countOpenImportSessionsIn(rd, q.TenantID)

	case []byte:
		return s.getClientKey(rd, q)

	case string:
		return s.getClientKey(rd, []byte(q))

	default:
		return nil, &InvalidQueryError{Reason: "unsupported query type"}
	}
}

// listKeys returns sorted keys matching the given prefix using a native PebbleDB
// prefix iterator. The metadata key is excluded from results.
func (s *PebbleStateMachine) listKeys(prefix string) ([]string, error) {
	return listKeysIn(s.reader, prefix)
}

// listKeysIn lists the client keys under prefix that rd holds. Lookup passes
// its admitted reader, so the scan is refused by a sealed barrier exactly as
// a key read is, never served from the raw database past the seal gate
// (#1804).
func listKeysIn(rd storage.Reader, prefix string) ([]string, error) {
	iterOpts := &storage.IteratorOptions{OnlyKeys: true}
	if prefix != "" {
		lower := []byte(prefix)
		iterOpts.LowerBound = lower
		iterOpts.UpperBound = prefixUpperBound(lower)
	}

	iter := rd.NewIterator(iterOpts)
	defer func() { _ = iter.Close() }()

	// When the prefix itself lies inside a reserved namespace whose owner
	// enumerates it, skip the internal key filter so that subsystem (the RBAC
	// stores, the relational row and index reader) can list its own records
	// through the PebbleStateMachine path.
	skipFilter := skipInternalKeyFilter(prefix)

	var keys []string
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		k := string(iter.Key())
		// Exclude internal metadata keys (prefixed with \x00) and
		// system keys used for roles, users, and indexes.
		if len(k) > 0 && k[0] == '\x00' {
			continue
		}
		if !skipFilter && isInternalKey(k) {
			continue
		}
		if prefix == "" || strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	if err := iter.Error(); err != nil {
		return nil, &ReadError{Key: prefix, Err: err}
	}

	sort.Strings(keys)
	if keys == nil {
		keys = []string{}
	}
	return keys, nil
}

// scanPrefix performs a prefix scan returning a map of key→value pairs.
// If limit > 0, at most that many entries are returned.
func (s *PebbleStateMachine) scanPrefix(pq *statemachine.PrefixQuery) (map[string][]byte, error) {
	return scanPrefixIn(s.reader, pq)
}

// scanPrefixIn returns the client records under pq.Prefix that rd holds.
// Lookup passes its admitted reader, so a sealed barrier refuses the scan
// rather than the raw database serving it past the seal gate (#1804).
func scanPrefixIn(rd storage.Reader, pq *statemachine.PrefixQuery) (map[string][]byte, error) {
	prefix := string(pq.Prefix)
	iterOpts := &storage.IteratorOptions{}
	if len(pq.Prefix) > 0 {
		iterOpts.LowerBound = pq.Prefix
		iterOpts.UpperBound = prefixUpperBound(pq.Prefix)
	}

	iter := rd.NewIterator(iterOpts)
	defer func() { _ = iter.Close() }()

	skipFilter := skipInternalKeyFilter(prefix)

	result := make(map[string][]byte)
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		k := string(iter.Key())
		if len(k) > 0 && k[0] == '\x00' {
			continue
		}
		if !skipFilter && isInternalKey(k) {
			continue
		}
		if prefix == "" || strings.HasPrefix(k, prefix) {
			val := iter.Value()
			if err := iter.Error(); err != nil {
				return nil, &ReadError{Key: k, Err: err}
			}
			cp := make([]byte, len(val))
			copy(cp, val)
			result[k] = cp
			if pq.Limit > 0 && len(result) >= pq.Limit {
				break
			}
		}
	}
	if err := iter.Error(); err != nil {
		return nil, &ReadError{Key: prefix, Err: err}
	}

	return result, nil
}

// prefixUpperBound computes the upper bound for a prefix scan. Returns nil
// if no upper bound can be computed (prefix is all 0xFF bytes).
func prefixUpperBound(prefix []byte) []byte {
	upper := make([]byte, len(prefix))
	copy(upper, prefix)
	for i := len(upper) - 1; i >= 0; i-- {
		if upper[i] < 0xFF {
			upper[i]++
			return upper[:i+1]
		}
	}
	return nil
}

// getClientKey performs a point lookup for a plain client Get/BytesLookup --
// the Lookup query carries the raw key itself, with no structured type
// naming it, unlike the lease table's own lease.LeaseTimeToLiveQuery or the
// import-staging queries above. It refuses -- reading as absent, exactly as
// listKeys and scanPrefix already exclude these keys from enumeration -- any
// key in the reserved 0x00 namespace: the lease table, the compaction
// table, and (go-qrdb#576) the import-staging table are state-machine
// bookkeeping, not client data, and the identical literal key must not be
// readable this way. ReservedKeyRefusal already refuses a client WRITE to
// one of these keys; this is that guard's read-side counterpart, which
// getKey alone does not provide (go-qrdb#576's security review: a plain Get
// of an import session's literal key answered with its data on sm_type
// pebble, the daemon's default).
func (s *PebbleStateMachine) getClientKey(rd storage.Reader, key []byte) ([]byte, error) {
	if len(key) > 0 && key[0] == 0x00 {
		return nil, &kv.KeyNotFoundError{Key: string(key)}
	}
	return s.getKey(rd, key)
}

// getStagedKey reads an import-staging record (pkg/importstage) by its
// literal key, translating getKey's *kv.KeyNotFoundError into (nil, nil) --
// found/not-found as a nil slice, not an error -- which is the contract
// pkg/service.BatchService.getSessionMeta/getSessionChunk read against.
// Unlike getClientKey it is reached only from the two ImportStage* query
// types above, never from a client-named raw key, so it does not refuse the
// reserved namespace itself.
func (s *PebbleStateMachine) getStagedKey(rd storage.Reader, key []byte) ([]byte, error) {
	v, err := s.getKey(rd, key)
	if err != nil {
		var notFound *kv.KeyNotFoundError
		if errors.As(err, &notFound) {
			return nil, nil
		}
		return nil, err
	}
	return v, nil
}

// getKey retrieves a single key's value, returning a defensive copy.
func (s *PebbleStateMachine) getKey(rd storage.Reader, key []byte) ([]byte, error) {
	// A put may store a record under the zero-length key, which the storage
	// reader refuses as a Get key: it is read through rd's iterator instead,
	// so the read keeps rd's seal check (#1804).
	if len(key) == 0 {
		return getEmptyKeyIn(rd)
	}
	val, err := rd.Get(key)
	if err != nil {
		return nil, &ReadError{Key: string(key), Err: err}
	}
	if val == nil {
		return nil, &kv.KeyNotFoundError{Key: string(key)}
	}
	return val, nil
}

// getEmptyKeyIn reads the record stored under the zero-length key through
// rd, the reader the caller's seal admission opened.
func getEmptyKeyIn(rd storage.Reader) ([]byte, error) {
	// The range below "\x00" holds the zero-length key alone, and rd's
	// iterator reads it under rd's seal check: a barrier that seals while
	// the read is in flight wipes the value and refuses the read, as rd.Get
	// does for every other key (Codex round 10 finding 8, #1804).
	iter := rd.NewIterator(&storage.IteratorOptions{UpperBound: []byte{0x00}})
	defer func() { _ = iter.Close() }()
	found := iter.SeekToFirst()
	var out []byte
	if found {
		out = iter.Value()
	}
	if err := iter.Error(); err != nil {
		return nil, &ReadError{Err: err}
	}
	if !found {
		return nil, &kv.KeyNotFoundError{}
	}
	if out == nil {
		out = []byte{}
	}
	return out, nil
}

// BytesLookup performs a zero-allocation byte-slice lookup for the NALookup
// interface. Returns a defensive copy of the value.
func (s *PebbleStateMachine) BytesLookup(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.db == nil {
		return nil, &NotOpenError{}
	}
	adm, err := s.seals.Admit()
	if err != nil {
		return nil, err
	}
	defer adm.Done()

	// go-quicraft's rsm routes a []byte query here rather than to Lookup,
	// so the reserved namespace must be refused here too -- see
	// getClientKey, the identical guard Lookup's own []byte/string cases
	// use.
	return s.getClientKey(s.reader.Admitted(adm), key)
}

// Sync flushes all pending writes to durable storage. Called before snapshot
// operations to ensure consistency.
func (s *PebbleStateMachine) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.db == nil {
		return &NotOpenError{}
	}

	if err := s.seals.Flush(s.db); err != nil {
		return &WriteError{Err: err}
	}
	return nil
}

// PrepareSnapshot creates a point-in-time snapshot of the database for use
// by SaveSnapshot. The returned *pebble.Snapshot must be closed after use.
func (s *PebbleStateMachine) PrepareSnapshot() (interface{}, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.db == nil {
		return nil, &NotOpenError{}
	}
	return newSealedSnapshot(s.db, s.seals)
}

// SaveSnapshot serializes the database state captured by PrepareSnapshot
// to the writer using the same wire format as the in-memory KV stores:
// [count:4 LE] then for each pair: [keyLen:4 LE][key][valLen:4 LE][val].
// Internal metadata keys are excluded from the snapshot.
func (s *PebbleStateMachine) SaveSnapshot(_ context.Context, snapshotCtx interface{}, w io.Writer, stopper <-chan struct{}) error {
	// The snapshot reads its store's files, so the save holds that store's
	// seal drain (the watch PrepareSnapshot paired with it) and a sealed
	// barrier refuses it. The save joins s.saves under s.mu while its store
	// is open; Close waits for it, so the database outlives the save.
	s.mu.RLock()
	ss, release, err := openSealedSnapshot(snapshotCtx, s.db)
	if err != nil {
		s.mu.RUnlock()
		return err
	}
	s.saves.Add(1)
	s.mu.RUnlock()
	defer s.saves.Done()
	defer release()
	snap := ss.snap
	defer func() { _ = snap.Close() }()

	// First pass: count non-metadata entries.
	iter, err := snap.NewIter(nil)
	if err != nil {
		return &SnapshotError{Op: "save", Err: err}
	}

	var counter snapshotEntryCounter
	for iter.First(); iter.Valid(); iter.Next() {
		k := iter.Key()
		if isNodeLocalKey(k) {
			continue
		}
		if err := counter.add(); err != nil {
			_ = iter.Close()
			return err
		}
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return &SnapshotError{Op: "save", Err: err}
	}
	_ = iter.Close()

	if err := binary.Write(w, binary.LittleEndian, counter.count()); err != nil {
		return &SnapshotError{Op: "save", Err: err}
	}

	// Second pass: write entries.
	iter, err = snap.NewIter(nil)
	if err != nil {
		return &SnapshotError{Op: "save", Err: err}
	}
	defer func() { _ = iter.Close() }()

	for iter.First(); iter.Valid(); iter.Next() {
		select {
		case <-stopper:
			return context.Canceled
		default:
		}

		k := iter.Key()
		if isNodeLocalKey(k) {
			continue
		}

		v, err := iter.ValueAndErr()
		if err != nil {
			return &SnapshotError{Op: "save", Err: err}
		}

		if err := writeSnapshotEntry(w, k, v); err != nil {
			return err
		}
	}

	return iter.Error()
}

// RecoverFromSnapshot restores the database state from the reader, replacing
// all existing data. Reads the same wire format written by SaveSnapshot.
func (s *PebbleStateMachine) RecoverFromSnapshot(_ context.Context, r io.Reader, stopper <-chan struct{}) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.db == nil {
		return &NotOpenError{}
	}

	// One quiesce lease spans the whole recovery, from the delete of the
	// old data through the commit of its replacement: a seal either refuses
	// recovery before anything is deleted or drains until it has finished.
	// The reload of the lessor and the audit chain after the commit reads
	// through the admission: a seal that closed the gate meanwhile refuses
	// every other reader, but drains this recovery to its end.
	adm, err := s.seals.Admit()
	if err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}
	defer adm.Done()

	// Clear all existing data.
	if err := s.clearAll(); err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}
	if recoverClearedHook != nil {
		recoverClearedHook()
	}

	var count uint32
	if err := binary.Read(r, binary.LittleEndian, &count); err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	for i := uint32(0); i < count; i++ {
		select {
		case <-stopper:
			return context.Canceled
		default:
		}

		var keyLen uint32
		if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
			return &SnapshotError{Op: "recover", Err: err}
		}
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(r, key); err != nil {
			return &SnapshotError{Op: "recover", Err: err}
		}

		var valLen uint32
		if err := binary.Read(r, binary.LittleEndian, &valLen); err != nil {
			return &SnapshotError{Op: "recover", Err: err}
		}
		val := make([]byte, valLen)
		if _, err := io.ReadFull(r, val); err != nil {
			return &SnapshotError{Op: "recover", Err: err}
		}

		if err := batch.Set(key, val, pebble.Sync); err != nil {
			return &SnapshotError{Op: "recover", Err: err}
		}
	}

	// The recovery's lease is already held; admitting again here could be
	// refused by a seal that closed the gate after the delete.
	if err := batch.Commit(pebble.Sync); err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}

	// The snapshot carried the lease table with the data it governs; the
	// lessor must now reflect it rather than the state it held before.
	if err := s.restoreLessor(adm); err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}

	// The snapshot carried the replicated audit table with the data it
	// governs, for exactly the same reason: a recovering replica never saw
	// the log that produced it.
	if err := s.restoreAuditChain(adm); err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}

	// The snapshot carried the index catalog with the entries it defines:
	// an index instance this replica built at another text encoding is
	// replaced by the recorded definition (go-qrdb#2601).
	if err := s.restoreIndexes(); err != nil {
		return &SnapshotError{Op: "recover", Err: err}
	}

	return nil
}

// clearAll removes all entries from the database using a range deletion.
func (s *PebbleStateMachine) clearAll() error {
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()

	if !iter.First() {
		return iter.Error()
	}
	firstKey := make([]byte, len(iter.Key()))
	copy(firstKey, iter.Key())

	if !iter.Last() {
		return iter.Error()
	}
	// DeleteRange is [start, end) so we need end > lastKey.
	lastKey := make([]byte, len(iter.Key())+1)
	copy(lastKey, iter.Key())
	lastKey[len(lastKey)-1] = 0xFF

	if err := iter.Error(); err != nil {
		return err
	}

	return s.db.DeleteRange(firstKey, lastKey, pebble.Sync)
}

// Close releases all resources held by the PebbleDB store.
func (s *PebbleStateMachine) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.db == nil {
		return nil
	}

	// No save can join while Close holds s.mu; wait for the running ones,
	// so no snapshot is read after its database closes.
	s.saves.Wait()
	s.seals.Close()
	err := s.db.Close()
	s.db = nil
	s.reader = nil
	return err
}

// GetHash computes a deterministic xxhash64 hash of all user key-value pairs
// in sorted order. Internal metadata keys are excluded.
func (s *PebbleStateMachine) GetHash() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.db == nil {
		return 0, &NotOpenError{}
	}
	release, err := admit(s.seals)
	if err != nil {
		return 0, err
	}
	defer release()

	h := xxhash.New()

	iter, err := s.db.NewIter(nil)
	if err != nil {
		return 0, &ReadError{Key: "", Err: err}
	}
	defer func() { _ = iter.Close() }()

	// PebbleDB iterates in sorted order by default.
	for iter.First(); iter.Valid(); iter.Next() {
		k := iter.Key()
		if isNodeLocalKey(k) {
			continue
		}
		v, err := iter.ValueAndErr()
		if err != nil {
			return 0, &ReadError{Key: string(k), Err: err}
		}
		_, _ = h.Write(k)
		_, _ = h.Write(v)
	}
	if err := iter.Error(); err != nil {
		return 0, &ReadError{Key: "", Err: err}
	}

	return h.Sum64(), nil
}

// ---------------------------------------------------------------------------
// Base KV update handlers
// ---------------------------------------------------------------------------

// A Raft state machine must not return a Go error from Update() for a
// deterministic consequence of valid client input (an invalid lease TTL, a
// time-series validation failure, or an operation against a subsystem not
// configured on this SM): that halts lastApplied and stalls the group. Such
// outcomes are encoded into sm.Result.Data with their kind —
// statemachine.CapabilityResult for an absent subsystem,
// statemachine.RefusalResult for a subsystem's own refusal — and surfaced to
// the client as a typed error by service.checkResultError.

// pebbleHandlePut processes a base KV Put command (OpPut=1). The payload
// is the full encoded command including the op byte.
func pebbleHandlePut(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	cmd, err := kv.DecodeCommand(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil, nil
	}

	// Capture previous value for index maintenance and watch notifications.
	oldValue, _ := s.getKeyInBatch(batch, cmd.Key)
	prevKv := s.watchPrevKV(batch, cmd.Key)

	// Index maintenance runs BEFORE the data write is staged: a unique
	// violation must refuse the whole write, never land it and then
	// discover the index disagrees.
	if res, handled, ierr := s.precheckAndUpdateIndexes(cmd.Key, oldValue, cmd.Value); handled {
		return res, nil, ierr
	}

	if err := batch.Set(cmd.Key, cmd.Value, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
	}

	// A base KV put carries no lease, so the key leaves any lease its previous
	// value was bound to.
	if err := s.bindLease(batch, cmd.Key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	var notifs []pebbleNotification
	if s.hub != nil {
		notifs = []pebbleNotification{{
			eventType: watch.EventPut,
			key:       cmd.Key,
			kv:        &qrdbkv.KeyValue{Key: cmd.Key, Value: cmd.Value},
			prevKv:    prevKv,
		}}
	}

	return sm.Result{Value: uint64(len(cmd.Value))}, notifs, nil
}

// pebbleHandlePutIfAbsent processes a base KV conditional put
// (OpPutIfAbsent=4). The payload is the full encoded command including the op
// byte.
//
// The existence check runs here, inside the Update path, against the state this
// replica has applied up to this log position — the same input on every replica
// producing the same decision, which is what keeps them identical. Doing the
// check on the proposer and then sending an unconditional Put would be a
// different operation with a window in which two proposers both observe
// "absent".
//
// A declined write is a normal outcome reported through Result.Value, not an
// error: the caller that lost the race received a correct answer, and returning
// an error here would surface as a failed proposal instead.
func pebbleHandlePutIfAbsent(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	cmd, err := kv.DecodeCommand(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil, nil
	}

	absent, getErr := s.keyIsAbsentInBatch(batch, cmd.Key)
	if getErr != nil {
		return sm.Result{}, nil, getErr
	}
	if !absent {
		return sm.Result{Value: kv.ResultNotStored}, nil, nil
	}

	// The key was absent, so there is no previous value to remove from any
	// index; still apply a unique violation BEFORE staging the write.
	if res, handled, ierr := s.precheckAndUpdateIndexes(cmd.Key, nil, cmd.Value); handled {
		return res, nil, ierr
	}

	if err := batch.Set(cmd.Key, cmd.Value, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
	}
	if err := s.bindLease(batch, cmd.Key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	// No prevKv: the key was absent, which is the only path that reaches here.
	var notifs []pebbleNotification
	if s.hub != nil {
		notifs = []pebbleNotification{{
			eventType: watch.EventPut,
			key:       cmd.Key,
			kv:        &qrdbkv.KeyValue{Key: cmd.Key, Value: cmd.Value},
		}}
	}

	return sm.Result{Value: kv.ResultStored}, notifs, nil
}

// pebbleHandleCompareAndDelete removes a key only when its stored value still
// equals the expected one.
//
// The comparison runs HERE, inside the apply path, against the state this
// replica has applied at this entry's log position. Comparing on the proposer
// and then proposing a plain delete leaves a window in which another caller
// legitimately claims the key, so the delete would remove a value the
// proposer never observed (go-qrdb#41).
//
// A refused delete is a normal outcome reported through Result.Value
// (protocol.ResultNotDeleted), never an error that would stall consensus.
//
// The read propagates its error rather than treating a fault as "no match":
// a local fault read that way would leave the key here while peers that read
// successfully removed it, diverging the group from an identical log.
func pebbleHandleCompareAndDelete(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	key, expected, err := protocol.DecodeCompareAndDelete(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(key); refused {
		return res, nil, nil
	}

	current, getErr := s.getKeyInBatch(batch, key)
	if getErr != nil {
		var notFound *kv.KeyNotFoundError
		if !errors.As(getErr, &notFound) {
			return sm.Result{}, nil, getErr
		}
		return sm.Result{Value: protocol.ResultNotDeleted}, nil, nil
	}
	if !bytes.Equal(current, expected) {
		return sm.Result{Value: protocol.ResultNotDeleted}, nil, nil
	}

	if err := s.removeIndexesOnDelete(key, current); err != nil {
		return sm.Result{}, nil, err
	}

	prevLease := s.leaseOf(key)
	if derr := batch.Delete(key, pebble.Sync); derr != nil {
		return sm.Result{}, nil, &WriteError{Err: derr}
	}
	if err := s.bindLease(batch, key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	var notifs []pebbleNotification
	if s.hub != nil {
		notifs = []pebbleNotification{{
			eventType: watch.EventDelete,
			key:       key,
			kv:        &qrdbkv.KeyValue{Key: key},
			prevKv:    &qrdbkv.KeyValue{Key: key, Value: current, LeaseID: prevLease},
		}}
	}

	return sm.Result{Value: protocol.ResultDeleted}, notifs, nil
}

// pebbleHandleCompareAndSwap replaces a key's value only when the value in
// this batch still equals expected.
//
// The read goes through getKeyInBatch, not the database, for the same reason
// the delete does: earlier operations in the same batch are not yet visible to
// the store, so reading past them would evaluate the guard against a stale
// value and decide differently from a replica whose batch was split
// differently.
//
// An absent key is NOT created — a swap moves a record between states, which
// is not a statement about a record that does not exist. Creating here would
// also make the operation indistinguishable from PutIfAbsent at a call site.
func pebbleHandleCompareAndSwap(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	key, expected, next, err := protocol.DecodeCompareAndSwap(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(key); refused {
		return res, nil, nil
	}

	current, getErr := s.getKeyInBatch(batch, key)
	if getErr != nil {
		var notFound *kv.KeyNotFoundError
		if !errors.As(getErr, &notFound) {
			return sm.Result{}, nil, getErr
		}
		return sm.Result{Value: protocol.ResultNotSwapped}, nil, nil
	}
	if !bytes.Equal(current, expected) {
		return sm.Result{Value: protocol.ResultNotSwapped}, nil, nil
	}

	if res, handled, ierr := s.precheckAndUpdateIndexes(key, current, next); handled {
		return res, nil, ierr
	}

	if serr := batch.Set(key, next, pebble.Sync); serr != nil {
		return sm.Result{}, nil, &WriteError{Err: serr}
	}

	// The lease survives the swap, as it does on the MVCC engine: a value edit
	// is not a reason to change the record's lifetime. The binding is
	// untouched, so the key stays in whatever lease it was in.
	var notifs []pebbleNotification
	if s.hub != nil {
		heldLease := s.leaseOf(key)
		notifs = []pebbleNotification{{
			eventType: watch.EventPut,
			key:       key,
			kv:        &qrdbkv.KeyValue{Key: key, Value: next, LeaseID: heldLease},
			prevKv:    &qrdbkv.KeyValue{Key: key, Value: current, LeaseID: heldLease},
		}}
	}

	return sm.Result{Value: protocol.ResultSwapped}, notifs, nil
}

// pebbleHandleGet processes a base KV Get command (OpGet=2). Gets are
// no-ops in the Update path (reads happen in Lookup).
func pebbleHandleGet(_ *PebbleStateMachine, _ *pebble.Batch, _ []byte) (sm.Result, []pebbleNotification, error) {
	return sm.Result{Value: 0}, nil, nil
}

// pebbleHandleDelete processes a base KV Delete command (OpDelete=3). The
// payload is the full encoded command including the op byte.
func pebbleHandleDelete(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	cmd, err := kv.DecodeCommand(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil, nil
	}
	notifs, err := s.deleteKey(batch, cmd.Key, nil)
	if err != nil {
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: 1}, notifs, nil
}

// deleteKey stages the delete of key into the apply batch with everything a
// delete carries: the key's secondary-index entries are removed and its lease
// binding released in the same batch, and, when there is a watch hub, a
// delete event is appended to notifs. The caller has already refused a
// reserved key.
func (s *PebbleStateMachine) deleteKey(batch *pebble.Batch, key []byte, notifs []pebbleNotification) ([]pebbleNotification, error) {
	// Capture previous value for index maintenance and watch notifications.
	oldValue, _ := s.getKeyInBatch(batch, key)
	prevKv := s.watchPrevKV(batch, key)

	if err := s.removeIndexesOnDelete(key, oldValue); err != nil {
		return nil, err
	}
	if err := batch.Delete(key, pebble.Sync); err != nil {
		return nil, &WriteError{Err: err}
	}
	if err := s.bindLease(batch, key, lease.NoLease); err != nil {
		return nil, err
	}
	if s.hub != nil {
		notifs = append(notifs, pebbleNotification{
			eventType: watch.EventDelete,
			key:       key,
			kv:        &qrdbkv.KeyValue{Key: key},
			prevKv:    prevKv,
		})
	}
	return notifs, nil
}

// pebbleHandleDeleteRange applies protocol.OpDeleteRange: it deletes every
// key in [start, end) -- through the end of the keyspace when end is empty --
// as OpDelete deletes each one, and reports how many it deleted. The keys are
// read through the apply batch, so an earlier entry of the same apply is
// seen. It writes no storage range tombstone, which would leave the keys'
// index entries and lease bindings behind and tell no watcher.
//
// A start in the reserved 0x00 namespace refuses; any other start sorts above
// that whole namespace, so no reserved record is in its range. Bounds that do
// not describe a range are refused in the result, as the engines refuse them,
// rather than halting apply.
func pebbleHandleDeleteRange(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	start, end, err := statemachine.DecodeDeleteRange(payload)
	var rangeErr *statemachine.InvalidRangeError
	if errors.As(err, &rangeErr) {
		return statemachine.RefusalResult(rangeErr), nil, nil
	}
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(start); refused {
		return res, nil, nil
	}
	iter, err := batch.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
	}
	var keys [][]byte
	for ok := iter.First(); ok; ok = iter.Next() {
		keys = append(keys, append([]byte(nil), iter.Key()...))
	}
	iterErr := iter.Error()
	_ = iter.Close()
	if iterErr != nil {
		return sm.Result{}, nil, &WriteError{Err: iterErr}
	}
	var notifs []pebbleNotification
	for _, key := range keys {
		if notifs, err = s.deleteKey(batch, key, notifs); err != nil {
			return sm.Result{}, nil, err
		}
	}
	return sm.Result{Value: uint64(len(keys))}, notifs, nil
}

// ---------------------------------------------------------------------------
// Extended protocol update handlers (MVCC-compatible, no revision tracking)
// ---------------------------------------------------------------------------

// pebbleHandleMVCCPut processes an MVCC Put command without revision
// tracking. The key-value pair is stored directly in PebbleDB, and the key is
// bound to the lease the write names -- or released from any lease, when it
// names none -- in the same batch.
func pebbleHandleMVCCPut(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	key, value, leaseID, err := protocol.DecodeMVCCPut(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(key); refused {
		return res, nil, nil
	}
	if res, refused := statemachine.LeaseRefusal(s.lessor, leaseID); refused {
		return res, nil, nil
	}

	// Capture previous value for watch notifications.
	prevKv := s.watchPrevKV(batch, key)

	if err := batch.Set(key, value, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
	}

	// The write does not maintain secondary indexes: a strict index over
	// key loses its mark (dropStrictMarks).
	if err := s.dropStrictMarks(batch, key); err != nil {
		return sm.Result{}, nil, err
	}

	if err := s.bindLease(batch, key, leaseID); err != nil {
		return sm.Result{}, nil, err
	}

	var notifs []pebbleNotification
	if s.hub != nil {
		notifs = []pebbleNotification{{
			eventType: watch.EventPut,
			key:       key,
			kv:        &qrdbkv.KeyValue{Key: key, Value: value, LeaseID: leaseID},
			prevKv:    prevKv,
		}}
	}

	return sm.Result{Value: uint64(len(value))}, notifs, nil
}

// pebbleHandleMVCCPutIfAbsent processes an MVCC conditional put
// (OpMVCCPutIfAbsent=65), storing only when the key is absent.
//
// It shares DecodeMVCCPut with the unconditional handler because the payload
// shape is identical; only the opcode and the guard differ. The guard runs
// inside Update so every replica evaluates it against the same applied state.
//
// There is no prevKv on the notification: the write only happens when the key
// was absent, so there is no previous value to report.
func pebbleHandleMVCCPutIfAbsent(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	key, value, leaseID, err := protocol.DecodeMVCCPut(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(key); refused {
		return res, nil, nil
	}
	if res, refused := statemachine.LeaseRefusal(s.lessor, leaseID); refused {
		return res, nil, nil
	}

	absent, getErr := s.keyIsAbsentInBatch(batch, key)
	if getErr != nil {
		return sm.Result{}, nil, getErr
	}
	if !absent {
		return sm.Result{Value: kv.ResultNotStored}, nil, nil
	}

	if err := batch.Set(key, value, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
	}

	// The write does not maintain secondary indexes: a strict index over
	// key loses its mark (dropStrictMarks).
	if err := s.dropStrictMarks(batch, key); err != nil {
		return sm.Result{}, nil, err
	}

	if err := s.bindLease(batch, key, leaseID); err != nil {
		return sm.Result{}, nil, err
	}

	var notifs []pebbleNotification
	if s.hub != nil {
		notifs = []pebbleNotification{{
			eventType: watch.EventPut,
			key:       key,
			kv:        &qrdbkv.KeyValue{Key: key, Value: value, LeaseID: leaseID},
		}}
	}

	return sm.Result{Value: kv.ResultStored}, notifs, nil
}

// pebbleHandleMVCCDelete processes an MVCC Delete command without
// revision tracking. The key is deleted directly from PebbleDB.
func pebbleHandleMVCCDelete(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	key, err := protocol.DecodeMVCCDelete(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(key); refused {
		return res, nil, nil
	}

	// Capture previous value for watch notifications.
	prevKv := s.watchPrevKV(batch, key)

	if err := batch.Delete(key, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
	}

	// The write does not maintain secondary indexes: a strict index over
	// key loses its mark (dropStrictMarks).
	if err := s.dropStrictMarks(batch, key); err != nil {
		return sm.Result{}, nil, err
	}

	// Release the key from the lease it was bound to, if any.
	if err := s.bindLease(batch, key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	var notifs []pebbleNotification
	if s.hub != nil {
		notifs = []pebbleNotification{{
			eventType: watch.EventDelete,
			key:       key,
			kv:        &qrdbkv.KeyValue{Key: key},
			prevKv:    prevKv,
		}}
	}

	return sm.Result{Value: 1}, notifs, nil
}

// ---------------------------------------------------------------------------
// Batch handler
// ---------------------------------------------------------------------------

// pebbleHandleBatch processes a batch of operations. All operations are
// executed atomically within the PebbleDB batch.
func pebbleHandleBatch(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	ops, err := protocol.DecodeBatch(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.OpKeys(ops)...); refused {
		return res, nil, nil
	}

	// Pre-validate the OPCODES: an operation this state machine cannot execute
	// refuses the whole batch and stages nothing (validatePebbleOps).
	if verr := validatePebbleOps(ops); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.OpsLeaseRefusal(s.lessor, ops); refused {
		return res, nil, nil
	}

	var notifs []pebbleNotification
	for _, op := range ops {
		opNotifs, execErr := pebbleExecuteOp(s, batch, op)
		if execErr != nil {
			return sm.Result{}, nil, execErr
		}
		notifs = append(notifs, opNotifs...)
	}

	return sm.Result{Value: uint64(len(ops))}, notifs, nil
}

// ---------------------------------------------------------------------------
// Transaction handler (compare-and-swap without MVCC revisions)
// ---------------------------------------------------------------------------

// pebbleHandleTransaction processes a compare-and-swap transaction.
// Evaluates all compares against current PebbleDB state, then atomically
// executes the success or failure operation set.
func pebbleHandleTransaction(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	txn, err := protocol.DecodeTransaction(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(append(statemachine.OpKeys(txn.SuccessOps), statemachine.OpKeys(txn.FailureOps)...)...); refused {
		return res, nil, nil
	}
	// The compare side needs the identical refusal, not only the write side:
	// a compare's result is observable to the proposer (which branch ran,
	// and for an ordering target, which way it leaned), so evaluating one
	// against a reserved key would make an ordinary transaction an
	// extraction oracle over state no caller may read directly.
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(txn.Compares)...); refused {
		return res, nil, nil
	}

	// Reject revision-based compares BEFORE evaluating anything. This state
	// machine keeps no MVCC revisions, so a create/mod-revision compare has
	// nothing meaningful to compare against. Silently treating every key as
	// revision 0 is the dangerous answer: a client written for the MVCC engine
	// does read-then-CAS, reads revision 0 here, compares equal, and commits —
	// so two concurrent writers both "succeed" and one update is lost with no
	// signal. Failing the transaction with an actionable message turns that
	// silent lost update into an obvious misconfiguration.
	//
	// This is a client-input outcome, so it is encoded into Result.Data as an
	// application error rather than returned as a Go error: returning an error
	// from Update() would stall the Raft apply loop for every client.
	for _, dc := range txn.Compares {
		if dc.Target == protocol.CompareTargetCreateRevision || dc.Target == protocol.CompareTargetModRevision {
			return statemachine.CapabilityResult("transaction: create_revision/mod_revision compares require " +
				"an MVCC state machine; this node runs a non-MVCC backend (set raft.sm_type: mvcc). " +
				"Compare on value or version instead."), nil, nil
		}
	}

	// Evaluate all compares against current state.
	succeeded := true
	for _, dc := range txn.Compares {
		holds, cerr := pebbleEvaluateCompare(s, batch, dc)
		if cerr != nil {
			return sm.Result{}, nil, cerr
		}
		if !holds {
			succeeded = false
			break
		}
	}

	// Select the operation set to execute.
	var ops []protocol.DecodedOp
	if succeeded {
		ops = txn.SuccessOps
	} else {
		ops = txn.FailureOps
	}

	// Pre-validate the OPCODES of the selected set: an operation this state
	// machine cannot execute refuses the whole transaction and stages nothing.
	if verr := validatePebbleOps(ops); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.OpsLeaseRefusal(s.lessor, ops); refused {
		return res, nil, nil
	}

	// Execute all operations atomically.
	var notifs []pebbleNotification
	for _, op := range ops {
		opNotifs, execErr := pebbleExecuteOp(s, batch, op)
		if execErr != nil {
			return sm.Result{}, nil, execErr
		}
		notifs = append(notifs, opNotifs...)
	}

	// Encode result: Value = op count, Data[0] = succeeded flag.
	var data [1]byte
	if succeeded {
		data[0] = 1
	}
	return sm.Result{Value: uint64(len(ops)), Data: data[:]}, notifs, nil
}

// pebbleEvaluateCompare evaluates a single transaction compare against the
// current PebbleDB state. This state machine keeps no MVCC revisions, so only
// value and version comparisons are meaningful: version degrades honestly (0
// when the key is absent, 1 when present), while create/mod-revision compares
// are rejected up front by pebbleHandleTransaction and therefore never reach
// this function. protocol.CompareHolds fails them closed rather than silently
// comparing every key against revision 0 if one ever arrives by another path.
func pebbleEvaluateCompare(s *PebbleStateMachine, batch *pebble.Batch, dc protocol.DecodedCompare) (bool, error) {
	// Only a missing key reads as nil (version 0). Any other read error is a
	// real fault and is returned: folding it into "absent" would let an
	// absence guard pass on an occupied key and write over its holder, and
	// because the fault is local to one replica, replicas whose read
	// succeeded would take the other branch from the identical log.
	val, err := s.getKeyInBatch(batch, dc.Key)
	if err != nil {
		var notFound *kv.KeyNotFoundError
		if !errors.As(err, &notFound) {
			return false, err
		}
		val = nil
	}
	return protocol.CompareHolds(dc, val), nil
}

// pebbleOpSupported reports whether pebbleExecuteOp can execute op. It is the
// single definition of that set, so the pre-flight check below and the
// dispatch itself cannot drift apart.
func pebbleOpSupported(op byte) bool {
	switch op {
	case protocol.OpMVCCPut, protocol.OpMVCCDelete:
		return true
	default:
		return false
	}
}

// validatePebbleOps rejects an operation set naming an operation this state
// machine cannot execute, BEFORE any of it is staged into the batch.
//
// The batch and transaction handlers walk their operations applying each in
// turn into the caller's pebble.Batch, so without this they refuse only on
// REACHING the unknown one, having already staged every operation before it --
// and the apply loop commits that batch regardless. While such a refusal
// halted Apply that was the lesser of two problems: the shard was poisoned
// anyway. Now that an unrecognised opcode is an application-level refusal the
// shard survives (go-qrdb#520), a partial write would become a lie the caller
// acts on: told the batch was refused, with half of it committed.
//
// A batch is atomic or it is nothing.
func validatePebbleOps(ops []protocol.DecodedOp) error {
	for _, op := range ops {
		if !pebbleOpSupported(op.Type) {
			return &protocol.UnknownOpError{Op: op.Type}
		}
	}
	return nil
}

// pebbleExecuteOp executes a single decoded operation (Put or Delete)
// within the PebbleDB batch. Returns watch notifications.
func pebbleExecuteOp(s *PebbleStateMachine, batch *pebble.Batch, op protocol.DecodedOp) ([]pebbleNotification, error) {
	switch op.Type {
	case protocol.OpMVCCPut:
		oldValue, _ := s.getKeyInBatch(batch, op.Key)
		prevKv := s.watchPrevKV(batch, op.Key)

		// A Batch/Transaction op executes unconditionally once its opcodes
		// are validated: pebbleExecuteOp has no per-op result slot to carry
		// an application-level outcome the way a single Put's sm.Result
		// does, so a unique conflict here -- unlike the single-op paths --
		// still surfaces as an apply-level error. The pre-check still runs
		// first so a conflict leaves no partial index mutation behind.
		if verr := engine.CheckUniqueViolation(nil, s.indexes, s.indexFields, s.indexScopes, op.Key, op.Value); verr != nil {
			return nil, verr
		}
		if err := s.updateIndexesOnWrite(op.Key, oldValue, op.Value); err != nil {
			return nil, err
		}

		if err := batch.Set(op.Key, op.Value, pebble.Sync); err != nil {
			return nil, &WriteError{Err: err}
		}

		if err := s.bindLease(batch, op.Key, op.LeaseID); err != nil {
			return nil, err
		}

		var notifs []pebbleNotification
		if s.hub != nil {
			notifs = []pebbleNotification{{
				eventType: watch.EventPut,
				key:       op.Key,
				kv:        &qrdbkv.KeyValue{Key: op.Key, Value: op.Value, LeaseID: op.LeaseID},
				prevKv:    prevKv,
			}}
		}
		return notifs, nil

	case protocol.OpMVCCDelete:
		oldValue, _ := s.getKeyInBatch(batch, op.Key)
		prevKv := s.watchPrevKV(batch, op.Key)

		if err := s.removeIndexesOnDelete(op.Key, oldValue); err != nil {
			return nil, err
		}

		if err := batch.Delete(op.Key, pebble.Sync); err != nil {
			return nil, &WriteError{Err: err}
		}

		if err := s.bindLease(batch, op.Key, lease.NoLease); err != nil {
			return nil, err
		}

		var notifs []pebbleNotification
		if s.hub != nil {
			notifs = []pebbleNotification{{
				eventType: watch.EventDelete,
				key:       op.Key,
				kv:        &qrdbkv.KeyValue{Key: op.Key},
				prevKv:    prevKv,
			}}
		}
		return notifs, nil

	default:
		return nil, &protocol.UnknownOpError{Op: op.Type}
	}
}

// ---------------------------------------------------------------------------
// Lease handlers
// ---------------------------------------------------------------------------

// pebbleHandleLeaseGrant creates a new lease with the specified TTL.
func pebbleHandleLeaseGrant(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	ttl, err := protocol.DecodeLeaseGrant(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if s.lessor == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	info, grantErr := s.lessor.Grant(pebbleLeaseWriter{batch: batch}, ttl)
	if grantErr != nil {
		// A lease-table write fault is local to this replica and must halt
		// apply, never be answered as a refusal its peers did not make.
		var twe *lease.TableWriteError
		if errors.As(grantErr, &twe) {
			return sm.Result{}, nil, grantErr
		}
		// Invalid TTL (and similar input-shaped grant failures) are
		// deterministic application errors: surface via the result payload
		// rather than stalling consensus.
		return statemachine.RefusalResult(grantErr), nil, nil
	}

	return sm.Result{Value: uint64(info.ID)}, nil, nil
}

// pebbleHandleLeaseRevoke expires a lease and deletes the keys still bound to
// it. A key re-put under another lease or with none since it was bound here
// has already left the lease (lease.Lessor.Bind) and is untouched.
func pebbleHandleLeaseRevoke(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	leaseID, err := protocol.DecodeLeaseRevoke(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if s.lessor == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	keys, revokeErr := s.lessor.Revoke(pebbleLeaseWriter{batch: batch}, leaseID)
	if revokeErr != nil {
		var nfe *lease.NotFoundError
		if errors.As(revokeErr, &nfe) {
			// Lease already gone — idempotent success so Raft Apply does not
			// stall on duplicate/replayed revoke proposals (e.g. the leader-side
			// expiry sweeper or deferred teardown).
			return sm.Result{Value: 0}, nil, nil
		}
		return sm.Result{}, nil, revokeErr
	}
	// The lessor has dropped the lease in memory; a failed Update restores
	// it from committed storage (restoreLessorAfterFailure).

	// Delete all attached keys.
	var notifs []pebbleNotification
	for _, key := range keys {
		prevKv := s.watchPrevKV(batch, key)
		if prevKv != nil {
			// The binding was released by Revoke above; the deleted value
			// belonged to this lease.
			prevKv.LeaseID = leaseID
		}

		// Deleting an absent key is not an error in Pebble, so a failure here
		// is a fault in the batch, local to this replica. Skipping the key
		// would leave it on this replica while its peers delete it.
		if delErr := batch.Delete(key, pebble.Sync); delErr != nil {
			return sm.Result{}, nil, &WriteError{Err: delErr}
		}
		// The revoke does not maintain secondary indexes: a strict index
		// over key loses its mark (dropStrictMarks).
		if err := s.dropStrictMarks(batch, key); err != nil {
			return sm.Result{}, nil, err
		}

		if s.hub != nil {
			notifs = append(notifs, pebbleNotification{
				eventType: watch.EventDelete,
				key:       key,
				kv:        &qrdbkv.KeyValue{Key: key},
				prevKv:    prevKv,
			})
		}
	}

	return sm.Result{Value: uint64(len(keys))}, notifs, nil
}

// pebbleHandleLeaseKeepAlive resets a lease's TTL.
func pebbleHandleLeaseKeepAlive(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	leaseID, err := protocol.DecodeLeaseKeepAlive(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if s.lessor == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	// The batch receives the deletion of the lease's checkpoint record, if it
	// has one (lease.Lessor.KeepAlive).
	l, kaErr := s.lessor.KeepAlive(pebbleLeaseWriter{batch: batch}, leaseID)
	if kaErr != nil {
		var nfe *lease.NotFoundError
		if errors.As(kaErr, &nfe) {
			// Lease already gone — idempotent success so Raft Apply does not
			// stall on duplicate/replayed keepalive proposals.
			return sm.Result{Value: 0, Data: protocol.EncodeLeaseKeepAliveNotFound(leaseID)}, nil, nil
		}
		return sm.Result{}, nil, kaErr
	}

	// The apply already computed the lease's post-reset state; carrying it
	// back in Data lets the service layer answer the caller from this
	// committed result instead of a second, separately linearized read
	// (go-qrdb#275).
	return sm.Result{Value: uint64(leaseID), Data: protocol.EncodeLeaseInfo(l.ID, l.GrantedTTL, l.RemainingTTL, l.Keys)}, nil, nil
}

// pebbleHandleLeaseCheckpoint records the leader's checkpoint of the remaining
// TTL of a batch of leases (lease.Lessor.ApplyCheckpoints), so that a replica
// that becomes leader counts each lease from what it had left. A storage fault
// is an apply fault, as for every lease-table write.
func pebbleHandleLeaseCheckpoint(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	token, index, cps, err := protocol.DecodeLeaseCheckpoint(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if s.lessor == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	if err := s.lessor.ApplyCheckpoints(pebbleLeaseWriter{batch: batch}, token, index, cps); err != nil {
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: uint64(len(cps))}, nil, nil
}

// ---------------------------------------------------------------------------
// Replicated audit chain handler
// ---------------------------------------------------------------------------

// pebbleHandleAuditAppend applies one protocol.OpAuditAppend command: either
// sub-type, append or prune, against the attached audit.Chain. The sequence
// number and hash digest for an append are assigned by Chain.Append itself,
// never read from the payload, which is what makes every replica compute the
// identical chain from the identical committed entry.
func (s *PebbleStateMachine) pebbleHandleAuditAppend(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	subtype, tenantID, body, err := protocol.DecodeAuditCommand(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if s.auditChain == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "audit"}), nil, nil
	}

	switch subtype {
	case protocol.AuditSubtypeAppend:
		var ev audit.AuditEvent
		if unmarshalErr := json.Unmarshal(body, &ev); unmarshalErr != nil {
			// The outer command decoded fine -- this is a well-formed body
			// that merely fails to unmarshal as an AuditEvent, a
			// deterministic consequence of the committed entry's own bytes
			// that every replica reaches identically, so it is a refusal,
			// not a halt. Contrast the unknown-subtype and truncated-framing
			// cases, which stay halts: those name a shape this binary does
			// not recognize at all, the same class as protocol.UnknownOpError.
			return statemachine.RefusalResult(&protocol.InvalidCommandError{Reason: "audit append: malformed event: " + unmarshalErr.Error()}), nil, nil
		}
		seq, appendErr := s.auditChain.Append(pebbleAuditWriter{batch: batch, getFault: s.auditGetFault}, tenantID, ev)
		if appendErr != nil {
			// A log-table fault -- a write or read fault, or a corrupt
			// table (statemachine.IsLogTableFault) -- is local to this
			// replica and must halt apply, never be answered as a refusal its
			// peers did not make: a replica whose append-once lookup could
			// not read the chain would otherwise skip a committed append.
			// This is the lease-table TableWriteError rule. Everything else
			// Append can return (a missing Timestamp, an event that will not
			// re-marshal) is a deterministic consequence of the bytes in the
			// committed entry: every replica reaches the identical refusal
			// from the identical input, so it is encoded as an application
			// result, the same way an invalid lease TTL is, rather than
			// returned as a Go error that would stall Raft on a command every
			// replica is equally unable to apply.
			if statemachine.IsLogTableFault(appendErr) {
				return sm.Result{}, nil, appendErr
			}
			return statemachine.RefusalResult(appendErr), nil, nil
		}
		return sm.Result{Value: seq}, nil, nil

	case protocol.AuditSubtypePrune:
		if len(body) != 8 {
			return sm.Result{}, nil, &protocol.InvalidCommandError{Reason: "audit prune: cutoff malformed"}
		}
		cutoff := binary.BigEndian.Uint64(body)
		// Prune computes its delete range from the Chain's own in-memory
		// head alone -- never from a storage read -- which is what makes it
		// independent of how many committed entries this Update call's
		// batch happens to pack together; see pkg/audit.Chain.Prune's doc
		// comment (go-qrdb audit-replicated review, B1). Every error it can
		// return is a fault in THIS replica's own storage, never a property
		// of the cutoff value, so there is nothing here that is a
		// legitimate per-replica refusal: it always halts apply.
		deleted, pruneErr := s.auditChain.Prune(pebbleAuditWriter{batch: batch}, tenantID, cutoff)
		if pruneErr != nil {
			return sm.Result{}, nil, pruneErr
		}
		return sm.Result{Value: uint64(deleted)}, nil, nil

	default:
		return sm.Result{}, nil, &protocol.InvalidCommandError{Reason: "audit command: unknown sub-type"}
	}
}

// pebbleHandleVerifiableLog applies one protocol.OpVerifiableLog command to
// the attached log registry, reading tree nodes from committed storage
// beneath what this update has staged. Classification -- refusal versus halt
// -- is statemachine.ApplyVerifiableLog's, shared with the MVCC engine.
func (s *PebbleStateMachine) pebbleHandleVerifiableLog(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	// The log's reads go through the reader Update admitted, so a gate
	// close after the update was admitted cannot refuse them mid-update.
	res, err := statemachine.ApplyVerifiableLog(s.logs, s.applyReader(), pebbleAuditWriter{batch: batch}, payload)
	return res, nil, err
}

// pebbleAuditWriter adapts a *pebble.Batch to vlog.Writer, mirroring
// pebbleLeaseWriter exactly.
type pebbleAuditWriter struct {
	batch *pebble.Batch
	// getFault is PebbleStateMachine.auditGetFault: nil in production.
	getFault func(key []byte) error
}

// Set stages key = value.
func (w pebbleAuditWriter) Set(key, value []byte) error {
	return w.batch.Set(key, value, pebble.Sync)
}

// Delete stages the removal of key.
func (w pebbleAuditWriter) Delete(key []byte) error {
	return w.batch.Delete(key, pebble.Sync)
}

// Get reads key through the apply batch (indexed, so it sees the writes
// staged earlier in the same Update call), copying the value before the
// closer is released. A missing key is storage.ErrKeyNotFound.
func (w pebbleAuditWriter) Get(key []byte) ([]byte, error) {
	if w.getFault != nil {
		if err := w.getFault(key); err != nil {
			return nil, err
		}
	}
	v, closer, err := w.batch.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, storage.ErrKeyNotFound
		}
		return nil, err
	}
	out := append([]byte(nil), v...)
	if cErr := closer.Close(); cErr != nil {
		return nil, cErr
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Chunked import session staging (go-qrdb#576)
//
// A session's metadata and staged chunks are written directly into
// PebbleDB through batch.Set, exactly like the lease table above -- never
// through the base KV Put path -- so the record is in the reserved 0x00
// namespace ReservedKeyRefusal already refuses a client write to, and
// getClientKey already refuses a client read of. See pkg/importstage and
// pkg/engine/mvcc_import_stage.go (the identical design on the "mvcc"
// raft.sm_type).
// ---------------------------------------------------------------------------

// pebbleHandleImportStage writes a session's metadata or one staged chunk.
func pebbleHandleImportStage(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	cmd, err := protocol.DecodeImportStage(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if s.lessor == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}
	// A staged record with no lease would never be reclaimed, so NoLease is
	// refused here rather than treated as "no lease named" the way an
	// ordinary put's optional lease is (statemachine.LeaseRefusal's own
	// rule, which this deliberately does not reuse).
	if cmd.LeaseID == lease.NoLease || !s.lessor.Has(cmd.LeaseID) {
		return statemachine.RefusalResult(&service.LeaseNotFoundError{LeaseID: cmd.LeaseID}), nil, nil
	}

	type write struct {
		key   []byte
		value []byte
	}
	var writes []write
	switch cmd.Kind {
	case protocol.ImportStageSetMeta:
		// Count and write commit at the SAME log position: Update() applies
		// every entry it was given, including a later ImportBegin packed
		// into the same batched call, strictly in order, so two concurrent
		// ImportBegin proposals can never both observe room for the last
		// slot of MaxSessions. countOpenImportSessions reads batch (the
		// in-flight apply batch merged over s.db), not s.db directly, so an
		// earlier entry in this SAME Update() call is already visible --
		// exactly the reason getKeyInBatch exists.
		if cmd.MaxSessions > 0 {
			open, err := countOpenImportSessions(batch, cmd.TenantID)
			if err != nil {
				return sm.Result{}, nil, err
			}
			if open >= int(cmd.MaxSessions) {
				return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, "import session quota exceeded")}, nil, nil
			}
		}
		writes = []write{
			{importstage.MetaKey(cmd.SessionID), cmd.Body},
			// The tenant-index entry commits in the SAME batch as the
			// metadata record, and is bound to the SAME lease, so it is
			// counted and reclaimed exactly in step with the session it
			// indexes -- see countOpenImportSessions and
			// pkg/importstage.TenantIndexKey.
			{importstage.TenantIndexKey(cmd.TenantID, cmd.SessionID), nil},
		}
	case protocol.ImportStageSetChunk:
		writes = []write{{importstage.ChunkKey(cmd.SessionID, cmd.Seq), cmd.Body}}
		if len(cmd.MetaBody) > 0 {
			// The chunk and the metadata that now accounts for it commit in
			// the SAME batch, exactly as putRawBatch committed them as one
			// Raft command before this package existed.
			writes = append(writes, write{importstage.MetaKey(cmd.SessionID), cmd.MetaBody})
		}
	default:
		return sm.Result{}, nil, &protocol.InvalidCommandError{Reason: "import stage: unknown kind"}
	}

	for _, w := range writes {
		if err := batch.Set(w.key, w.value, pebble.Sync); err != nil {
			return sm.Result{}, nil, &WriteError{Err: err}
		}
		if err := s.bindLease(batch, w.key, cmd.LeaseID); err != nil {
			return sm.Result{}, nil, err
		}
	}
	return sm.Result{Value: 1}, nil, nil
}

// countOpenImportSessions counts tenantID's open sessions via its tenant
// index (pkg/importstage.TenantIndexKey), reading only keys -- iter.Key(),
// never iter.ValueAndErr() -- so the cost is independent of how many bytes
// those sessions have staged (go-qrdb#576's security review measured the
// previous MVCC-range implementation, which read every chunk's value, at up
// to ~1 GiB per call at default limits). r is batch during
// pebbleHandleImportStage's own apply (an indexed *pebble.Batch, whose
// NewIter merges the batch's uncommitted writes over s.db -- see
// getKeyInBatch); a Lookup counts with countOpenImportSessionsIn instead.
func countOpenImportSessions(r pebble.Reader, tenantID string) (int, error) {
	prefix := importstage.TenantIndexScanPrefix(tenantID)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixUpperBound(prefix)})
	if err != nil {
		return 0, &ReadError{Key: string(prefix), Err: err}
	}
	defer func() { _ = iter.Close() }()

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}
	if err := iter.Error(); err != nil {
		return 0, &ReadError{Key: string(prefix), Err: err}
	}
	return count, nil
}

// countOpenImportSessionsIn is countOpenImportSessions for a Lookup: it
// counts through the lookup's admitted reader, so a sealed barrier refuses
// the count instead of the raw database answering it past the seal gate
// (#1804).
func countOpenImportSessionsIn(rd storage.Reader, tenantID string) (int, error) {
	prefix := importstage.TenantIndexScanPrefix(tenantID)
	iter := rd.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpperBound(prefix), OnlyKeys: true})
	defer func() { _ = iter.Close() }()

	count := 0
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		count++
	}
	if err := iter.Error(); err != nil {
		return 0, &ReadError{Key: string(prefix), Err: err}
	}
	return count, nil
}

// ---------------------------------------------------------------------------
// Index handlers
// ---------------------------------------------------------------------------

// pebbleHandleIndexCreate creates a new secondary index backed by the
// same PebbleDB instance.
func (s *PebbleStateMachine) pebbleHandleIndexCreate(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	// record is the catalog record of the definition this create applies:
	// the payload, unless the definition applied differs from the command
	// (an encoding-only rebuild keeps the existing definition, a rebuild
	// never moves an index off the ordered encoding).
	record := payload
	redefined := false
	// The rescope check, the clear and the backfill below read the store, so
	// the create holds the seal drain throughout and a sealed barrier refuses
	// it before it reads or changes anything.
	release, err := admit(s.seals)
	if err != nil {
		return sm.Result{}, nil, err
	}
	defer release()

	valueType := engine.IndexCreateValueType(opts)
	// The key scope composes the namespace half read back off name (every
	// transport namespaces both keys and index names identically) with the
	// declared half the creator named (opts.KeyPrefix, go-qrdb#410). Both
	// maintenance on every subsequent write and this create's own backfill
	// below apply it, which is what keeps an index named for one database
	// from indexing another database's keys sharing this same shard.
	scope := engine.ComposeIndexScope(name, opts.KeyPrefix)
	existing, exists := s.indexes[name]
	// rebound reports that an earlier entry of the same Update bound the
	// name to the apply batch: the entries that create staged are in the
	// batch alone, so this create clears and writes through it, and for a
	// text index its rescope check and backfill read it (reboundView). A
	// numeric create reads what it reads on the merge base, whatever bound
	// the name before it.
	// A binding bindRevisedRebuilds made ahead of a revised rebuild is not
	// one: it stages the writes in the batch and reads the batch over
	// committed storage, which holds what the unbound index wrote.
	binding, rebound := s.batchBound[name]
	rebound = rebound && !binding.early && batch != nil
	reboundView := rebound && valueType != index.IndexValueTypeNumeric
	// A create carrying KeyOrderRecord applies the revised rules: the
	// one-way encoding upgrade that keeps the definition, and the
	// value-ordered path below that stages the rebuild with its catalog
	// record in the apply batch. A create without the flag applies the rules
	// every member applied before the flag, whatever index it applies over,
	// so a member that predates the flag reaches the same state. The
	// catalog record carries the flag, so a restore knows the revised form
	// built the index. The flag covers text indexes only: a numeric create
	// carrying it applies the rules a create without it applies.
	revised := opts.KeyOrderRecord && valueType != index.IndexValueTypeNumeric
	// The shard's index cap is checked against the index set the create
	// applies over, so every replica reaches the same verdict.
	if index.CreateExceedsCap(exists, len(s.indexes), opts.MaxIndexes) {
		return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil, nil
	}
	// A new index whose entries would share a key range with one the shard
	// holds is refused before anything is written, for a command carrying
	// protocol.IndexCreateOptions.NameRanges (go-qrdb#2753).
	if !exists && opts.NameRanges {
		if other, collides := index.NameRangeCollision(name, s.indexes); collides {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeConflictMessage(name, other))}, nil, nil
		}
	}
	if exists {
		// A create naming an index ANOTHER owner holds is refused rather than
		// adopted (go-qrdb#426), as an application error so consensus advances.
		owner := s.indexOwners[name]
		if index.CheckCreateOwner(name, owner, opts.Owner) != nil {
			return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, owner)}, nil, nil
		}
		// Index already present under the same owner, value type and key
		// scope — idempotent success so Raft Apply does not stall on
		// duplicate create proposals. Existence is otherwise keyed by name
		// only: a same-owner re-create diverging in field or uniqueness is a
		// no-op (original wins). A different value type
		// (engine.IndexCreateValueType) or key scope falls through and
		// rebuilds the index at the requested one: the clear below removes
		// the old terms and the backfill covers only the new scope. A
		// key-scope difference rebuilds only for a command carrying
		// protocol.IndexCreateOptions.Rescope, proposed once
		// featuregate.IndexRescope is enabled: one without it (an older
		// proposer, a historical log) keeps the existing index and its
		// original scope, as every replica of the merge base does.
		// A command asking for the ordered text encoding over an index stored
		// at an older one (indexdef.TextEncodingUpgrade) rebuilds the index
		// from its records, keeping its definition (indexdef.RebuildOptions).
		// Any other rebuild keeps an ordered index ordered
		// (indexdef.KeepTextEncoding).
		definition, defined := s.indexConfigs[name]
		sameDefinition := s.indexValueTypes[name] == valueType && (!opts.Rescope || bytes.Equal(s.indexScopes[name], scope))
		// The first revised create over an index a create without the flag
		// built rebuilds it as an upgrade does, so the index is recorded and
		// marked; a revised create over a marked index of its definition and
		// encoding changes nothing.
		adopt := revised && defined && opts.KeyOrder && !opts.Numeric && !s.indexKeyOrderRecord[name]
		// The first strict create over a unique index a create without
		// UniqueStrict built -- whose backfill skipped any duplicate it met,
		// before the feature activated or before a restart -- does not adopt
		// it: it rebuilds it as an upgrade does, so the duplicate check below
		// reads the records and refuses on a duplicate, leaving the index as
		// it was, and a rebuild records and marks the index strict. The
		// uniqueness is the retained definition's, not the command's: a
		// same-definition re-create keeps the original's uniqueness
		// (indexdef.RebuildOptions), so one asking for none -- the API
		// default -- rebuilds a unique index as unique, and must check it.
		tighten := revised && defined && opts.KeyOrder && !opts.Numeric && opts.UniqueStrict &&
			(definition.Unique || definition.Type == index.IndexTypeUnique) && !s.indexUniqueStrict[name]
		if sameDefinition && !adopt && !tighten && !indexdef.TextEncodingUpgrade(existing, defined, opts) {
			return sm.Result{Value: 1}, nil, nil
		}
		// What follows clears the entries under the name, and with them those
		// of any index sharing its key range: a command carrying
		// protocol.IndexCreateOptions.NameRangesRebuild is refused here
		// instead (go-qrdb#2825).
		if opts.NameRangesRebuild {
			if other, collides := index.NameRangeCollision(name, s.indexes); collides {
				return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeReplaceMessage(name, other))}, nil, nil
			}
		}
		if sameDefinition {
			fieldName = s.indexFields[name]
			opts = indexdef.RebuildOptions(definition, opts)
			scope = s.indexScopes[name]
			redefined = true
		} else if kept := indexdef.KeepTextEncoding(existing, true, opts); kept.KeyOrder != opts.KeyOrder {
			opts = kept
			redefined = true
		}
		// A rebuild of an ordered text index the revised form built keeps
		// that form whatever the command carries: a create without the flag
		// proposed before featuregate.IndexKeyOrderRecord, or on a member yet
		// to observe it, can commit after the revised create, and must not
		// drop the mark or record the index without the flag (go-qrdb#2633).
		// The marker is read from the existing index, as the engine does
		// (MVCCEngine.handleIndexCreate).
		if !revised && s.indexKeyOrderRecord[name] && opts.KeyOrder && valueType != index.IndexValueTypeNumeric {
			opts.KeyOrderRecord = true
			revised = true
			redefined = true
		}
		// A rebuild of a unique index a strict create built keeps it strict
		// the same way: a command without UniqueStrict, proposed before
		// featuregate.IndexUniqueStrict was enabled, can commit after the
		// strict create and must not clear the mark or record the index
		// without the flag. The mark is replicated state, so every member
		// applies this rule alike.
		if s.indexUniqueStrict[name] && !opts.UniqueStrict && opts.Unique && opts.KeyOrder && valueType != index.IndexValueTypeNumeric {
			opts.KeyOrderRecord = true
			opts.UniqueStrict = true
			revised = true
			redefined = true
		}
		if opts.Rescope && opts.Unique && !bytes.Equal(s.indexScopes[name], scope) {
			// The check reads the view the backfill below reads: the apply
			// batch for a key-order create of the revised form, or for a
			// create of a name an earlier entry of the same Update bound to
			// the batch, so a duplicate an earlier entry of the same Update
			// staged refuses the rescope as it does on a member that applied
			// that entry in its own Update; committed storage otherwise, as
			// before the flag.
			var view pebble.Reader = s.db
			if reboundView || (revised && pebbleOrderedCreate(batch, opts)) {
				view = batch
			}
			conflict, err := s.rescopeHasDuplicates(view, fieldName, scope, engine.UniqueCheckConfig(pebbleIndexConfig(name, opts), valueType, opts), opts.UniqueStrict)
			if err != nil {
				return sm.Result{}, nil, err
			}
			if conflict {
				return engine.RescopeConflictResult(name), nil, nil
			}
		}
	}

	// A unique value-ordered create of the revised form carrying UniqueStrict
	// or KeyOrderUnique (go-qrdb#2752, as both engines) is refused when the records its backfill reads -- the apply batch, so
	// records earlier entries of the same Update staged count as they do on
	// a member that applied them in their own Update -- already hold two
	// equal values in its scope. The check runs before anything is staged
	// or closed, and stages nothing itself, so the refusal leaves the
	// existing index's definition, entries and catalog record as they were
	// (go-qrdb#2675, go-qrdb#2676). A revised create without the flag applies the rules of the release before it:
	// no refusal, and its backfill skips a violating entry.
	// The service proposes UniqueStrict for every text create once the
	// feature is enabled, since the uniqueness a same-owner re-create applies
	// is the retained definition's (indexdef.RebuildOptions), not the
	// request's. A create whose applied definition is not unique has no
	// uniqueness to check, so it applies as one without the flag.
	// The catalog record of such a create is encoded again without the
	// flag (strictDropped), so no record a decoder from before the flag
	// refuses is kept for an index the flag does not apply to.
	strictDropped := opts.UniqueStrict && !opts.Unique
	if !opts.Unique {
		opts.UniqueStrict = false
	}
	ordered := revised && pebbleOrderedCreate(batch, opts)
	if res, refused, err := s.revisedUniqueDuplicates(batch, name, fieldName, scope, valueType, opts, ordered); err != nil || refused {
		return res, nil, err
	}
	if exists {
		if err := existing.Close(); err != nil {
			return sm.Result{}, nil, err
		}
	}

	// Sparse is carried on the config for fidelity with the command; no Index
	// implementation reads it, so nothing observable changes here.
	//
	// CaseSensitive is derived from the command instead of left at its zero
	// value. This handler used to discard the flag, so an
	// index:"case_insensitive" definition became a case-SENSITIVE index and a
	// lookup for "Alpha" over a stored "alpha" answered empty with a nil error
	// (go-qrdb#34).
	cfg := pebbleIndexConfig(name, opts)
	idx, idxErr := pebbleindex.NewWithConfig(s.db, name, cfg)
	if idxErr != nil {
		return sm.Result{}, nil, idxErr
	}

	// Entries already stored under the name -- left by a create applied
	// again over storage that outlived the in-memory index, possibly in an
	// older term encoding -- are cleared before the backfill rebuilds them.
	// A value-ordered create of the revised form binds the index to the
	// apply batch first, so the clear and the backfill are staged with the
	// catalog record and a failed commit leaves none of them (go-qrdb#2633).
	// So does any create of a name an earlier entry of the same Update bound
	// to the batch: the entries that entry staged are in the batch alone, so
	// a clear of committed storage would leave them, and its own writes must
	// not land ahead of the batch's.
	var live index.Index = idx
	// A create in an Update that runs a revised rebuild later
	// (bindRevisedRebuilds), of its own name or another's, stages its clear
	// and entries in the batch too, so the rebuild's failed commit leaves
	// none of them (go-qrdb#2677); it reads what it reads unbound.
	early := !ordered && !rebound && batch != nil && len(s.revisedRebuilds) > 0
	if ordered || rebound || early {
		bound, ok := indexbatch.Bind(idx, batch)
		if !ok {
			return sm.Result{}, nil, &indexBindError{Name: name}
		}
		live = bound
		s.bindIndex(name, bound, idx, early)
	}
	if err := live.Clear(); err != nil {
		return sm.Result{}, nil, err
	}

	// The composed scope bounds maintenance on every subsequent write and
	// this create's own backfill below.
	s.indexes[name] = live
	s.indexOwners[name] = opts.Owner
	s.indexFields[name] = fieldName
	s.indexScopes[name] = scope
	s.indexValueTypes[name] = valueType
	s.indexConfigs[name] = cfg
	if revised {
		s.indexKeyOrderRecord[name] = true
	} else {
		delete(s.indexKeyOrderRecord, name)
	}
	if ordered && opts.Unique && opts.UniqueStrict {
		s.indexUniqueStrict[name] = true
	} else {
		delete(s.indexUniqueStrict, name)
	}

	// A value-ordered text create of the revised form (opts.KeyOrder with
	// opts.KeyOrderRecord, proposed only once every member applies it,
	// featuregate.IndexKeyOrderRecord) backfills from the indexed apply
	// batch into the index bound to it, so its entries include
	// the records earlier entries of the same Update staged and commit with
	// them. It records its definition, text encoding included, in the index
	// catalog in the same batch, so a reopened store or a snapshot recovery
	// restores the index at the encoding its entries were written in
	// (restoreIndexes). Its backfill returns a scan or storage failure, so
	// the Update fails and abandons the batch, and the shard stops on this
	// replica rather than committing an incomplete index with its record; a
	// restart restores the index from committed storage and replays the
	// entry (unbindIndexes, restoreIndexes).
	//
	// A create without the flag applies what every member applied before
	// it: a key-order create (featuregate.IndexKeyOrder) backfills from the
	// apply batch and records its definition in it, and any other create
	// reads committed storage and removes a record an earlier create under
	// the name left, so no stale definition is restored.
	if ordered || (!revised && opts.KeyOrder && batch != nil) {
		if redefined || strictDropped {
			rebuilt, err := indexdef.Record(name, fieldName, opts)
			if err != nil {
				return sm.Result{}, nil, err
			}
			record = rebuilt
		}
		if ordered {
			if err := s.backfillIndexStrict(batch, live, fieldName, scope, opts.UniqueStrict); err != nil {
				return sm.Result{}, nil, err
			}
		} else {
			s.backfillIndex(batch, live, fieldName, scope)
		}
		if err := batch.Set(index.CatalogKey(name), record, nil); err != nil {
			return sm.Result{}, nil, err
		}
		return sm.Result{Value: 1}, nil, nil
	}
	// A text create over a name bound to the batch reads it, as the index it
	// rebuilds stages its entries there; a numeric create reads committed
	// storage, as on the merge base.
	var src pebble.Reader = s.db
	if reboundView {
		src = batch
	}
	s.backfillIndex(src, live, fieldName, scope)
	if exists {
		if err := deleteCatalogRecord(batch, name); err != nil {
			return sm.Result{}, nil, err
		}
	}

	return sm.Result{Value: 1}, nil, nil
}

// pebbleHandleIndexDrop removes a secondary index and clears all its entries.
// If the index does not exist the operation is a no-op; Raft state machine
// handlers must be idempotent so that cleanup proposals (e.g. deferred test
// teardown) do not return a fatal Apply error that would stall consensus.
func (s *PebbleStateMachine) pebbleHandleIndexDrop(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	name, dropOpts, err := protocol.DecodeIndexDropOpts(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	idx, ok := s.indexes[name]
	if !ok {
		// Index already gone — idempotent success.
		return sm.Result{Value: 1}, nil, nil
	}
	// An owner-checked drop removes only its caller's index (go-qrdb#426).
	if owner := s.indexOwners[name]; index.CheckDropOwner(name, owner, dropOpts.CheckOwner, dropOpts.Owner) != nil {
		return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, owner)}, nil, nil
	}

	if err := idx.Clear(); err != nil {
		return sm.Result{}, nil, err
	}
	if err := idx.Close(); err != nil {
		return sm.Result{}, nil, err
	}
	// A value-ordered create recorded the definition in the index catalog;
	// the drop removes it in the apply batch, so a reopened store or a
	// snapshot recovery never restores the dropped index.
	if err := deleteCatalogRecord(batch, name); err != nil {
		return sm.Result{}, nil, err
	}
	s.forgetIndex(name)

	return sm.Result{Value: 1}, nil, nil
}

// pebbleIndexConfig is the definition an index create applying opts builds
// over the store, the same for the apply path and the restore path
// (restoreIndexes).
//
// Sparse is carried on the config for fidelity with the command; no Index
// implementation reads it. CaseSensitive is derived from the command instead
// of left at its zero value: the handler used to discard the flag, so an
// index:"case_insensitive" definition became a case-SENSITIVE index
// (go-qrdb#34). A create builds the index at the current term encoding, and
// its text entries at the encoding the command asks for, which it asks for
// only once every replica can (featuregate.IndexKeyOrder).
func pebbleIndexConfig(name string, opts protocol.IndexCreateOptions) index.IndexConfig {
	return index.IndexConfig{
		Name:            name,
		Unique:          opts.Unique,
		Sparse:          opts.Sparse,
		ValueType:       engine.IndexCreateValueType(opts),
		KeyPrefix:       opts.KeyPrefix,
		EncodingVersion: index.NumericEncodingVersion,
		TextEncoding:    engine.IndexCreateTextEncoding(opts),
		CaseSensitive:   !opts.CaseInsensitive,
		Owner:           opts.Owner,
	}
}

// pebbleOrderedCreate reports whether a create of the revised form applying
// opts takes the value-ordered path of pebbleHandleIndexCreate: a text
// definition carrying the key-order flag, applied with an apply batch. Its uniqueness check,
// clear and backfill read and write the batch and its definition is
// recorded in it.
func pebbleOrderedCreate(batch *pebble.Batch, opts protocol.IndexCreateOptions) bool {
	return batch != nil && opts.KeyOrder && engine.IndexCreateValueType(opts) != index.IndexValueTypeNumeric
}

// boundIndex is an index a create bound to the apply batch and the
// store-bound instance with the same definition it is returned to once the
// Update commits.
type boundIndex struct {
	bound  index.Index
	stored index.Index
	// early marks a binding made only so the index writes ahead of a
	// revised rebuild later in the Update are staged in the apply batch
	// (bindRevisedRebuilds); a create over it reads what it reads over an
	// index no earlier entry bound.
	early bool
	// prior is the definition the name served before the running Update
	// first bound it, nil when the name served no index: a failed Update
	// restores it (unbindIndexes).
	prior *priorIndex
}

// notePrior records in updatePriors the in-memory definition name serves
// now, or nil when it serves none, unless the running Update recorded one
// for it already.
func (s *PebbleStateMachine) notePrior(name string) {
	if _, noted := s.updatePriors[name]; noted {
		return
	}
	if s.updatePriors == nil {
		s.updatePriors = make(map[string]*priorIndex)
	}
	if _, held := s.indexes[name]; !held {
		s.updatePriors[name] = nil
		return
	}
	s.updatePriors[name] = &priorIndex{
		owner:          s.indexOwners[name],
		field:          s.indexFields[name],
		scope:          s.indexScopes[name],
		valueType:      s.indexValueTypes[name],
		cfg:            s.indexConfigs[name],
		keyOrderRecord: s.indexKeyOrderRecord[name],
		uniqueStrict:   s.indexUniqueStrict[name],
	}
}

// priorIndex is the in-memory definition of an index as it stood before a
// create of the running Update rebuilt it.
type priorIndex struct {
	owner          string
	field          string
	scope          []byte
	valueType      index.IndexValueType
	cfg            index.IndexConfig
	keyOrderRecord bool
	uniqueStrict   bool
}

// forgetIndex removes the index named name and its per-name state from
// memory; it leaves its entries and catalog record as they are.
func (s *PebbleStateMachine) forgetIndex(name string) {
	// A drop applied in an Update is the Update's first change to the name
	// when it comes first: a create a later entry binds restores, on
	// failure, what the name served before the drop.
	if s.applying != nil {
		s.notePrior(name)
	}
	delete(s.indexes, name)
	delete(s.indexOwners, name)
	delete(s.indexFields, name)
	delete(s.indexScopes, name)
	delete(s.indexValueTypes, name)
	delete(s.indexConfigs, name)
	delete(s.indexKeyOrderRecord, name)
	delete(s.indexUniqueStrict, name)
}

// bindIndex records that the index named name is served, for the rest of
// the running Update, by bound: its writes, and those of every later entry
// of the Update, are staged in the apply batch, and its reads -- a later
// put's uniqueness check among them -- see the entries staged there.
func (s *PebbleStateMachine) bindIndex(name string, bound, stored index.Index, early bool) {
	if s.batchBound == nil {
		s.batchBound = make(map[string]boundIndex)
	}
	b := boundIndex{bound: bound, stored: stored, early: early}
	if earlier, ok := s.batchBound[name]; ok {
		_ = earlier.stored.Close()
	}
	// The definition before the Update's first change to the name: an
	// earlier drop or bind of the same Update noted it already.
	s.notePrior(name)
	b.prior = s.updatePriors[name]
	s.batchBound[name] = b
}

// bindRevisedRebuilds binds to batch, before the first entry of the Update
// applies, every index it holds when an entry of entries may rebuild one by
// the value-ordered path of the revised form: a text create, top-level or wrapped in a guard,
// that carries protocol.IndexCreateOptions.KeyOrderRecord or applies over an
// index the revised form built, which pebbleHandleIndexCreate rebuilds by
// that path even when the create names no key-order flag. The index writes
// of the entries ahead of that create -- a put's maintenance of every index
// over its key among them -- are then staged in the batch the rebuild commits atomically with its
// clear, its backfill and its catalog record, so a failed commit leaves
// none of them (go-qrdb#2677). A name no index holds yet is bound by the
// earlier create that makes it (pebbleHandleIndexCreate).
//
// Binding changes only where the writes are staged: a bound index reads the
// batch over committed storage, which holds every write an unbound one
// made, so each entry reaches the result it reaches over an unbound index.
// An index the binder refuses stays unbound; the create that names it
// refuses it in turn.
func (s *PebbleStateMachine) bindRevisedRebuilds(batch *pebble.Batch, entries []sm.Entry) {
	s.revisedRebuilds = nil
	if batch == nil {
		return
	}
	for _, e := range entries {
		payload, ok := pebbleIndexCreatePayload(e.Cmd)
		if !ok {
			continue
		}
		name, _, opts, err := protocol.DecodeIndexCreateOpts(payload)
		if err != nil || engine.IndexCreateValueType(opts) == index.IndexValueTypeNumeric {
			continue
		}
		if !opts.KeyOrderRecord && !s.indexKeyOrderRecord[name] {
			continue
		}
		if s.revisedRebuilds == nil {
			s.revisedRebuilds = make(map[string]bool)
		}
		s.revisedRebuilds[name] = true
	}
	if len(s.revisedRebuilds) == 0 {
		return
	}
	// Every index is bound, not only those rebuilt: a write ahead of the
	// rebuild maintains every index over its key, and an entry an unbound
	// index wrote to committed storage would survive the rebuild's failed
	// commit while the record write it serves was abandoned.
	for name, stored := range s.indexes {
		if _, bound := s.batchBound[name]; bound {
			continue
		}
		bound, ok := indexbatch.Bind(stored, batch)
		if !ok {
			continue
		}
		s.indexes[name] = bound
		s.bindIndex(name, bound, stored, true)
	}
}

// pebbleIndexCreatePayload returns the index-create payload cmd applies,
// top-level or as the inner command of an OpGuarded entry, and false when
// cmd applies no index create. These are the only forms dispatch applies a
// create in: OpBatch and OpTransaction carry put and delete operations alone
// (pebbleOpSupported), and protocol.DecodeGuarded refuses a nested guard. A guard whose compares fail leaves the create unapplied; binding
// it anyway changes only where the Update's index writes are staged.
func pebbleIndexCreatePayload(cmd []byte) ([]byte, bool) {
	if len(cmd) > 0 && cmd[0] == protocol.OpGuarded {
		_, inner, err := protocol.DecodeGuarded(cmd[1:])
		if err != nil {
			return nil, false
		}
		cmd = inner
	}
	if len(cmd) == 0 || cmd[0] != protocol.OpIndexCreate {
		return nil, false
	}
	return cmd[1:], true
}

// unbindIndexes ends the binding of every index bound to the apply batch of
// the Update that is ending, so no index writes to a batch that has been
// committed or abandoned. When the Update committed, each index still bound
// is returned to its store-bound instance; one dropped after it was bound
// stays dropped. When it failed, the batch and everything staged in it are
// abandoned, and the name serves again the index it served before the
// Update, under that index's definition, or none when it served none.
// Only names bound to the batch are restored: an index the failed Update
// dropped and no later entry re-bound, a create built outside the batch and
// their key-order marks stay as the failed Update left them. A failed Update
// is fail-stop -- the shard stops, and a reopen restores the index set from
// committed storage (restoreIndexes) -- so this restore keeps reads of the
// names it covers consistent until then, and promises no retry on this open
// store.
//
// A prior index that cannot be opened again is returned, and recorded in
// indexRestoreErr so every later Update is refused until a reopen restores
// the index set from committed storage: carrying on would leave this
// replica's index set different from the one storage and its peers hold.
func (s *PebbleStateMachine) unbindIndexes(failed bool) error {
	defer func() { s.updatePriors = nil }()
	s.revisedRebuilds = nil
	// The failed batch staged nothing, so the catalog record of an index a
	// write cleared the strict mark of still carries it: the mark is set
	// again. A name a create bound is restored from its prior below, noted
	// before the mark was cleared.
	for name := range s.strictCleared {
		if _, bound := s.batchBound[name]; failed && !bound {
			if _, held := s.indexes[name]; held {
				s.indexUniqueStrict[name] = true
			}
		}
	}
	s.strictCleared = nil
	var restoreErr error
	for name, b := range s.batchBound {
		delete(s.batchBound, name)
		cur, held := s.indexes[name]
		if !failed {
			if held && cur == b.bound {
				s.indexes[name] = b.stored
			} else {
				_ = b.stored.Close()
			}
			continue
		}
		if held {
			_ = cur.Close()
		}
		_ = b.stored.Close()
		s.forgetIndex(name)
		// The failed batch staged nothing, so committed storage still holds
		// the entries of the index the name served before the Update: it is
		// served again under its prior definition, so until the shard stops
		// and a reopen restores the index set, reads find the index a replica
		// that never ran the failed Update holds -- an index without a catalog record included, whose
		// definition nothing else keeps (go-qrdb#2660, go-qrdb#2675).
		if b.prior != nil {
			if err := s.restorePriorIndex(name, b.prior); err != nil {
				restoreErr = errors.Join(restoreErr, err)
			}
		}
	}
	if restoreErr != nil {
		s.indexRestoreErr = restoreErr
	}
	return restoreErr
}

// restorePriorIndex serves name again over committed storage under the
// definition prior records.
func (s *PebbleStateMachine) restorePriorIndex(name string, prior *priorIndex) error {
	idx, err := restorePriorIndexOpen(s.db, name, prior.cfg)
	if err != nil {
		return fmt.Errorf("pebble: restore index %q after a failed Update: %w", name, err)
	}
	s.indexes[name] = idx
	s.indexOwners[name] = prior.owner
	s.indexFields[name] = prior.field
	s.indexScopes[name] = prior.scope
	s.indexValueTypes[name] = prior.valueType
	s.indexConfigs[name] = prior.cfg
	if prior.keyOrderRecord {
		s.indexKeyOrderRecord[name] = true
	}
	if prior.uniqueStrict {
		s.indexUniqueStrict[name] = true
	}
	return nil
}

// restorePriorIndexOpen opens the index restorePriorIndex serves again. A
// variable so a test can fail it.
var restorePriorIndexOpen = pebbleindex.NewWithConfig

// deleteCatalogRecord removes the index-catalog record of the index named
// name in batch, if the batch's view holds one. Only a key-order create
// writes a record (pebbleHandleIndexCreate), so a store where none was ever
// written stages nothing here, as a member that predates the record does.
func deleteCatalogRecord(batch *pebble.Batch, name string) error {
	if batch == nil {
		return nil
	}
	key := index.CatalogKey(name)
	_, closer, err := batch.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := closer.Close(); err != nil {
		return err
	}
	return batch.Delete(key, nil)
}

// restoreIndexes rebuilds the in-memory index set from the index catalog a
// value-ordered create recorded (pebbleHandleIndexCreate): a reopened store
// or a snapshot recovery replays no create, so without the record an index
// would be lost, or served by an instance built for another text encoding
// than its stored entries (go-qrdb#2601). Each recorded definition replaces
// the instance held under its name; an instance whose index stores ordered
// text entries but has no record is withdrawn, since the storage it reads no
// longer defines it. Other instances -- built by creates that predate the
// record -- are kept, as before the record existed.
func (s *PebbleStateMachine) restoreIndexes() error {
	start, end := index.CatalogRange()
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return err
	}
	type restored struct {
		name, fieldName string
		opts            protocol.IndexCreateOptions
	}
	var defs []restored
	for iter.First(); iter.Valid(); iter.Next() {
		name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(iter.Value())
		if err != nil {
			_ = iter.Close()
			return err
		}
		defs = append(defs, restored{name: name, fieldName: fieldName, opts: opts})
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return err
	}
	if err := iter.Close(); err != nil {
		return err
	}

	recorded := make(map[string]bool, len(defs))
	for _, d := range defs {
		recorded[d.name] = true
	}
	for name, idx := range s.indexes {
		if recorded[name] || index.TextEncodingOf(idx) != index.TextEncodingVersion {
			continue
		}
		_ = idx.Close()
		s.forgetIndex(name)
	}
	for _, d := range defs {
		valueType := engine.IndexCreateValueType(d.opts)
		cfg := pebbleIndexConfig(d.name, d.opts)
		idx, err := pebbleindex.NewWithConfig(s.db, d.name, cfg)
		if err != nil {
			return err
		}
		if old, ok := s.indexes[d.name]; ok {
			_ = old.Close()
		}
		s.indexes[d.name] = idx
		s.indexOwners[d.name] = d.opts.Owner
		s.indexFields[d.name] = d.fieldName
		s.indexScopes[d.name] = engine.ComposeIndexScope(d.name, d.opts.KeyPrefix)
		s.indexValueTypes[d.name] = valueType
		s.indexConfigs[d.name] = cfg
		// The flag covers text indexes only (pebbleHandleIndexCreate).
		if d.opts.KeyOrderRecord && valueType != index.IndexValueTypeNumeric {
			s.indexKeyOrderRecord[d.name] = true
		} else {
			delete(s.indexKeyOrderRecord, d.name)
		}
		// A strict create recorded the flag with its definition
		// (pebbleHandleIndexCreate).
		if d.opts.KeyOrderRecord && d.opts.KeyOrder && d.opts.Unique && d.opts.UniqueStrict && valueType != index.IndexValueTypeNumeric {
			s.indexUniqueStrict[d.name] = true
		} else {
			delete(s.indexUniqueStrict, d.name)
		}
	}
	return nil
}

// backfillIndex populates idx from every currently-stored key within scope
// whose value carries fieldName, for an index just created over EXISTING
// data. A scan failure or a single entry's insert failure must not fail the
// create apply (that would stall consensus), so both are logged and the
// index is left as complete as the backfill could make it -- mirroring
// pkg/engine's BackfillIndex contract for the "mvcc"/engine-backed state
// machines.
func (s *PebbleStateMachine) backfillIndex(src pebble.Reader, idx index.Index, fieldName string, scope []byte) {
	start, end := pebbleBackfillRange(scope)
	iter, err := src.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		slog.Warn("pebble: index backfill scan failed; index created without backfill",
			"field", fieldName, "error", err)
		return
	}
	defer func() { _ = iter.Close() }()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if statemachine.IsReservedKey(key) || !engine.KeyInScope(scope, key) {
			continue
		}
		val, verr := iter.ValueAndErr()
		if verr != nil || len(val) == 0 {
			continue
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(val, &fields) != nil {
			continue
		}
		raw, exists := fields[fieldName]
		if !exists {
			continue
		}
		keyCopy := make([]byte, len(key))
		copy(keyCopy, key)
		if err := idx.Put(keyCopy, engine.UnquoteJSON(raw)); err != nil {
			slog.Warn("pebble: index backfill entry failed; index built without this entry",
				"field", fieldName, "key", string(keyCopy), "error", err)
		}
	}
	if err := iter.Error(); err != nil {
		slog.Warn("pebble: index backfill scan failed partway; index built without the remainder",
			"field", fieldName, "error", err)
	}
}

// backfillPutHook, when set by a test, runs before each entry
// backfillIndexStrict puts; an error it returns is that put's error. Nil in
// production.
var backfillPutHook func(key []byte) error

// backfillIndexStrict is backfillIndex for a value-ordered text create of
// the revised form (pebbleHandleIndexCreate), whose index is bound to the
// apply batch: a scan, value-read or storage failure of an entry's put ends
// the backfill and is returned, so the create's Update fails and abandons
// the batch instead of an incomplete index committing with its catalog
// record and lastApplied; a restart replays the entry (unbindIndexes).
// A unique violation -- two keys holding one value of a unique index -- is
// returned too when uniqueStrict is set (protocol.IndexCreateOptions.
// UniqueStrict): that create refused duplicates before staging, so one here
// means the index would commit without an entry. Without it the later key
// is left out, as backfillIndex leaves it and as the release before the
// flag does, so every member applies the command alike.
func (s *PebbleStateMachine) backfillIndexStrict(src pebble.Reader, idx index.Index, fieldName string, scope []byte, uniqueStrict bool) error {
	start, end := pebbleStrictBackfillRange(scope, uniqueStrict)
	iter, err := src.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return &ReadError{Key: string(start), Err: err}
	}
	defer func() { _ = iter.Close() }()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if statemachine.IsReservedKey(key) || !engine.KeyInScope(scope, key) {
			continue
		}
		val, verr := iter.ValueAndErr()
		if verr != nil {
			return &ReadError{Key: string(key), Err: verr}
		}
		if len(val) == 0 {
			continue
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(val, &fields) != nil {
			continue
		}
		raw, exists := fields[fieldName]
		if !exists {
			continue
		}
		keyCopy := make([]byte, len(key))
		copy(keyCopy, key)
		if err := backfillPut(idx, keyCopy, engine.UnquoteJSON(raw)); err != nil {
			var dup *index.UniqueViolationError
			if uniqueStrict || !errors.As(err, &dup) {
				return err
			}
			slog.Warn("pebble: index backfill entry failed; index built without this entry",
				"field", fieldName, "key", string(keyCopy), "error", err)
		}
	}
	if err := iter.Error(); err != nil {
		return &ReadError{Key: string(start), Err: err}
	}
	return nil
}

// backfillPut puts one backfilled entry into idx, through backfillPutHook
// first when a test set it.
func backfillPut(idx index.Index, key, value []byte) error {
	if backfillPutHook != nil {
		if err := backfillPutHook(key); err != nil {
			return err
		}
	}
	return idx.Put(key, value)
}

// rescopeHasDuplicates reports whether two keys of scope hold the same
// normalized value of fieldName, over the keys backfillIndex reads, or, for a
// create carrying UniqueStrict (uniqueStrict), the keys backfillIndexStrict
// reads (pebbleStrictBackfillRange).
func (s *PebbleStateMachine) rescopeHasDuplicates(src pebble.Reader, fieldName string, scope []byte, cfg index.IndexConfig, uniqueStrict bool) (bool, error) {
	start, end := pebbleStrictBackfillRange(scope, uniqueStrict)
	iter, err := src.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return false, err
	}
	defer func() { _ = iter.Close() }()

	check := engine.NewUniqueScopeCheck(fieldName, scope, cfg)
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if statemachine.IsReservedKey(key) {
			continue
		}
		val, verr := iter.ValueAndErr()
		if verr != nil {
			continue
		}
		if check.Conflict(key, val) {
			return true, nil
		}
	}
	return false, iter.Error()
}

// revisedUniqueDuplicates refuses a unique value-ordered text create of the
// revised form (ordered: revised and read through the apply batch, see
// pebbleOrderedCreate) that carries protocol.IndexCreateOptions.KeyOrderUnique
// or protocol.IndexCreateOptions.UniqueStrict when the records in its scope,
// read through the apply batch its backfill reads, hold a value twice, as
// both engines do (go-qrdb#2752, go-qrdb#2675, go-qrdb#2676). The refusal is
// an application conflict answered before anything is cleared or written,
// so the create leaves the index set and the catalog as they were. A create
// without either flag -- every revised create of the release that
// introduced KeyOrderRecord -- reports false, and its backfill skips the
// second record of a duplicated value as that release does. Any other create
// reports false.
func (s *PebbleStateMachine) revisedUniqueDuplicates(batch *pebble.Batch, name, fieldName string, scope []byte, valueType index.IndexValueType, opts protocol.IndexCreateOptions, ordered bool) (sm.Result, bool, error) {
	if !ordered || !opts.Unique || (!opts.KeyOrderUnique && !opts.UniqueStrict) {
		return sm.Result{}, false, nil
	}
	conflict, err := s.rescopeHasDuplicates(batch, fieldName, scope, engine.UniqueCheckConfig(pebbleIndexConfig(name, opts), valueType, opts), opts.UniqueStrict)
	if err != nil {
		return sm.Result{}, false, fmt.Errorf("pebble: unique check of index %s: %w", name, err)
	}
	if !conflict {
		return sm.Result{}, false, nil
	}
	return sm.Result{Data: indexdef.UniqueConflict(name)}, true, nil
}

// pebbleBackfillRange returns the [start, end) key range an index-create
// backfill scans for scope. A scoped index reads only its own keyspace; an
// unscoped one keeps the whole-keyspace range this engine has always used.
func pebbleBackfillRange(scope []byte) (start, end []byte) {
	if len(scope) == 0 {
		return []byte{0x00}, []byte{0xFF}
	}
	if e := prefixUpperBound(scope); e != nil {
		return scope, e
	}
	return scope, []byte{0xFF}
}

// pebbleStrictBackfillRange is pebbleBackfillRange for a create carrying
// protocol.IndexCreateOptions.UniqueStrict (uniqueStrict): where
// pebbleBackfillRange falls back to the single-byte 0xFF end -- an unscoped
// index, or a scope with no exclusive end -- it ends instead just above the
// longest key the scope can hold, scope followed by
// protocol.MaxClientKeyLength+1 0xFF bytes (pebbleStrictScopeEnd), so the
// duplicate check and the backfill read the keys that begin with 0xFF too,
// as MVCCEngine's strict scan does (strictBackfillRange, keyspaceEnd). A
// strict rebuild clears every entry first, and one that skipped those keys
// would commit a strict index without the entries ordinary puts gave them.
// The bound keeps the scan to client keys: every record this state machine
// keeps for itself (the last-applied index, the lease, compaction, audit,
// import-staging and index-catalog tables, and the internal namespaces of
// service.IsInternalKey) begins below 0xFF and is not the zero-length key,
// so the strict scan reads none the ordinary scan does not. Every other
// create keeps pebbleBackfillRange, so a command a member without
// featuregate.IndexUniqueStrict applies too applies as the release that
// wrote it did. An unscoped strict create has no lower bound:
// pebbleBackfillRange starts at 0x00, above the zero-length key a record can
// be stored under, so the strict scan starts below it.
func pebbleStrictBackfillRange(scope []byte, uniqueStrict bool) (start, end []byte) {
	start, end = pebbleBackfillRange(scope)
	if uniqueStrict && len(scope) == 0 {
		start = nil
	}
	if uniqueStrict && bytes.Equal(end, []byte{0xFF}) {
		end = pebbleStrictScopeEnd(scope)
	}
	return start, end
}

// pebbleStrictScopeEnd is the exclusive upper bound of every key scope can
// hold: a key in scope is scope followed by at most
// protocol.MaxClientKeyLength bytes of a client key, so it sorts below
// scope followed by MaxClientKeyLength+1 0xFF bytes.
func pebbleStrictScopeEnd(scope []byte) []byte {
	end := make([]byte, 0, len(scope)+protocol.MaxClientKeyLength+1)
	end = append(end, scope...)
	return append(end, bytes.Repeat([]byte{0xFF}, protocol.MaxClientKeyLength+1)...)
}

// updateIndexesOnWrite maintains every registered secondary index for a
// write of newValue under key, removing any entry oldValue (nil if there was
// none) contributed and adding the new one. A unique-constraint violation
// aborts and returns the error; callers MUST call this BEFORE staging the
// key/value write into the Raft-applied batch, so a refused write never
// lands in the state machine.
//
// index.Index writes its own entries directly (it is not an
// index.BatchableIndex over this engine's raw *pebble.Batch), so this is not
// joined into the SAME low-level Pebble transaction as the data write below
// it -- unlike pkg/engine's UpdateIndexesBatch, which shares one
// storage.Batch with both. The window that leaves open is a crash between
// this call and the data batch's Commit, which pebble.Sync-backed writes
// make vanishingly rare and which an operator recovers from exactly as they
// would any other interrupted Raft apply.
func (s *PebbleStateMachine) updateIndexesOnWrite(key, oldValue, newValue []byte) error {
	if len(s.indexes) == 0 || statemachine.IsReservedKey(key) {
		return nil
	}

	var newFields map[string]json.RawMessage
	if json.Unmarshal(newValue, &newFields) != nil {
		return nil // not a flat JSON object; nothing to index
	}
	var oldFields map[string]json.RawMessage
	if len(oldValue) > 0 {
		_ = json.Unmarshal(oldValue, &oldFields) // best-effort
	}

	for name, idx := range s.indexes {
		scope := s.indexScopes[name]
		if !engine.KeyInScope(scope, key) {
			continue
		}
		fieldName, ok := s.indexFields[name]
		if !ok {
			continue
		}

		if oldFields != nil {
			if oldRaw, exists := oldFields[fieldName]; exists {
				if err := idx.Delete(key, engine.UnquoteJSON(oldRaw)); err != nil {
					return err
				}
			}
		}
		if newRaw, exists := newFields[fieldName]; exists {
			if err := idx.Put(key, engine.UnquoteJSON(newRaw)); err != nil {
				return err
			}
		}
	}
	return nil
}

// precheckAndUpdateIndexes performs index maintenance for a write of
// newValue under key in the two steps a unique constraint requires: a
// READ-ONLY pre-check first (engine.CheckUniqueViolation), encoded as a
// non-fatal application result when it fails so Raft consensus still
// advances, and the actual index mutation (updateIndexesOnWrite) only once
// that pre-check has passed.
//
// Letting idx.Put's OWN internal uniqueness check discover the conflict --
// what this engine did before -- returns a Go error from the apply path.
// go-quicraft treats that as a state machine FAULT, not a declined write:
// an ordinary, expected unique-constraint rejection trips its SM circuit
// breaker and the shard stops serving, exactly the failure
// pkg/engine's MVCCEngine.handleBaseKVPut's own comment warns against for
// the identical reason.
//
// handled=true means the caller must return (res, notifs, err) immediately
// without touching its data batch. handled=false means maintenance
// succeeded (or there was nothing to maintain) and the caller proceeds to
// its own write.
func (s *PebbleStateMachine) precheckAndUpdateIndexes(key, oldValue, newValue []byte) (res sm.Result, handled bool, err error) {
	if verr := engine.CheckUniqueViolation(nil, s.indexes, s.indexFields, s.indexScopes, key, newValue); verr != nil {
		var uce *engine.UniqueConstraintError
		if errors.As(verr, &uce) {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, uce.Error())}, true, nil
		}
		return sm.Result{}, true, verr
	}
	// Uniqueness was pre-validated above, so any error here is a genuine
	// storage fault and is correctly fatal.
	if err := s.updateIndexesOnWrite(key, oldValue, newValue); err != nil {
		return sm.Result{}, true, err
	}
	return sm.Result{}, false, nil
}

// removeIndexesOnDelete removes every registered secondary index's entry
// for key, given the value it held before the delete.
func (s *PebbleStateMachine) removeIndexesOnDelete(key, oldValue []byte) error {
	if len(s.indexes) == 0 || len(oldValue) == 0 || statemachine.IsReservedKey(key) {
		return nil
	}
	var oldFields map[string]json.RawMessage
	if json.Unmarshal(oldValue, &oldFields) != nil {
		return nil
	}
	for name, idx := range s.indexes {
		scope := s.indexScopes[name]
		if !engine.KeyInScope(scope, key) {
			continue
		}
		fieldName, ok := s.indexFields[name]
		if !ok {
			continue
		}
		if oldRaw, exists := oldFields[fieldName]; exists {
			if err := idx.Delete(key, engine.UnquoteJSON(oldRaw)); err != nil {
				return err
			}
		}
	}
	return nil
}

// dropStrictMarks clears the strict mark (indexUniqueStrict) of every strict
// index whose scope holds key, for a write that changes key without
// maintaining secondary indexes: an MVCC-compatible put or delete, or a
// lease revoke deleting the keys bound to the lease. The index may no longer
// index every record in its scope, so the mark can no longer establish that
// a same-definition strict create is safe to skip: the next strict create
// rebuilds the index from its records and checks them for duplicates, as
// over a lenient build (pebbleHandleIndexCreate). The catalog record is
// rewritten without the flag in batch, so a reopened store or a snapshot
// recovery restores the index unmarked too; a failed Update restores the
// mark (unbindIndexes). The mark is replicated state and the writes that
// clear it are committed commands, so every member clears it alike.
func (s *PebbleStateMachine) dropStrictMarks(batch *pebble.Batch, key []byte) error {
	for name := range s.indexUniqueStrict {
		if !engine.KeyInScope(s.indexScopes[name], key) {
			continue
		}
		if s.applying != nil {
			s.notePrior(name)
		}
		if err := unmarkCatalogStrict(batch, name); err != nil {
			return fmt.Errorf("pebble: clear the strict mark of index %q: %w", name, err)
		}
		delete(s.indexUniqueStrict, name)
		if s.strictCleared == nil {
			s.strictCleared = make(map[string]bool)
		}
		s.strictCleared[name] = true
	}
	return nil
}

// unmarkCatalogStrict rewrites the catalog record of the index named name in
// batch without protocol.IndexCreateOptions.UniqueStrict. A batch whose view
// holds no record stages nothing.
func unmarkCatalogStrict(batch *pebble.Batch, name string) error {
	if batch == nil {
		return nil
	}
	key := index.CatalogKey(name)
	raw, closer, err := batch.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	payload := append([]byte(nil), raw...)
	if err := closer.Close(); err != nil {
		return err
	}
	recName, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return err
	}
	if !opts.UniqueStrict {
		return nil
	}
	opts.UniqueStrict = false
	record, err := indexdef.Record(recName, fieldName, opts)
	if err != nil {
		return err
	}
	return batch.Set(key, record, nil)
}

// ---------------------------------------------------------------------------
// Time-series handlers
// ---------------------------------------------------------------------------

// pebbleHandleTSWrite stores a single time-series data point.
func (s *PebbleStateMachine) pebbleHandleTSWrite(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	if s.ts == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSWrite(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if err := s.tsStage(batch, func(b storage.Batch) error {
		if err := timeseries.AdmitMetrics(b, []string{params.Metric}, params.MaxMetrics); err != nil {
			return err
		}
		return s.ts.Write(b, params.Metric, params.Value, time.Unix(0, params.Timestamp), params.Tags)
	}); err != nil {
		return tsRefusalResult(err)
	}

	return sm.Result{Value: 1}, nil, nil
}

// pebbleHandleTSWriteBatch stores multiple time-series data points.
func (s *PebbleStateMachine) pebbleHandleTSWriteBatch(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	if s.ts == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, maxMetrics, err := protocol.DecodeTSWriteBatch(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	points := make([]timeseries.DataPoint, len(params))
	for i, p := range params {
		points[i] = timeseries.DataPoint{
			Metric:    p.Metric,
			Value:     p.Value,
			Timestamp: time.Unix(0, p.Timestamp),
			Tags:      p.Tags,
		}
	}

	if err := s.tsStage(batch, func(b storage.Batch) error {
		if err := timeseries.AdmitMetrics(b, engine.TSBatchMetrics(params), maxMetrics); err != nil {
			return err
		}
		return s.ts.WriteBatch(b, points)
	}); err != nil {
		return tsRefusalResult(err)
	}

	return sm.Result{Value: uint64(len(points))}, nil, nil
}

// pebbleHandleTSWritePoint stores a single validated time-series data point.
func (s *PebbleStateMachine) pebbleHandleTSWritePoint(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	if s.ts == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSWrite(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	dp := &timeseries.DataPoint{
		Metric:    params.Metric,
		Value:     params.Value,
		Timestamp: time.Unix(0, params.Timestamp),
		Tags:      params.Tags,
	}
	if err := s.tsStage(batch, func(b storage.Batch) error {
		if err := timeseries.AdmitMetrics(b, []string{params.Metric}, params.MaxMetrics); err != nil {
			return err
		}
		return s.ts.WritePoint(b, dp)
	}); err != nil {
		return tsRefusalResult(err)
	}

	return sm.Result{Value: 1}, nil, nil
}

// pebbleHandleTSDeleteSeries deletes time-series data matching criteria.
func (s *PebbleStateMachine) pebbleHandleTSDeleteSeries(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	if s.ts == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSDeleteSeries(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	req := &timeseries.DeleteRequest{
		Metric: params.Metric,
		Tags:   params.Tags,
	}
	if params.StartNs != 0 {
		req.StartTime = time.Unix(0, params.StartNs)
	}
	if params.EndNs != 0 {
		req.EndTime = time.Unix(0, params.EndNs)
	}

	if err := s.tsStage(batch, func(b storage.Batch) error {
		return s.ts.DeleteSeries(b, req)
	}); err != nil {
		return tsFailure(err, statemachine.RefusalResult)
	}

	return sm.Result{Value: 1}, nil, nil
}

// pebbleHandleTSSetRetention sets the retention policy for a metric.
func (s *PebbleStateMachine) pebbleHandleTSSetRetention(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	if s.ts == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSSetRetention(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	policy := &timeseries.RetentionPolicy{
		Duration:    time.Duration(params.DurationNs),
		Resolution:  time.Duration(params.ResolutionNs),
		Aggregation: timeseries.AggFunc(params.Aggregation),
	}

	if err := s.tsStage(batch, func(b storage.Batch) error {
		return s.ts.SetRetentionPolicy(b, params.Metric, policy)
	}); err != nil {
		return tsFailure(err, statemachine.RefusalResult)
	}

	return sm.Result{Value: 1}, nil, nil
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// baseKVOps is the set of opcodes whose handlers decode through
// kv.DecodeCommand and therefore need the full command, op byte included.
var baseKVOps = map[byte]struct{}{
	kv.OpPut:         {},
	kv.OpGet:         {},
	kv.OpDelete:      {},
	kv.OpPutIfAbsent: {},
}

// isBaseKVOp reports whether op belongs to the base KV protocol.
func isBaseKVOp(op byte) bool {
	_, ok := baseKVOps[op]
	return ok
}

// keyIsAbsentInBatch answers the existence guard both conditional-put handlers
// ask, distinguishing a MISSING key from a key that could not be READ.
//
// Only *kv.KeyNotFoundError means absent. Any other error is a real read
// fault and is returned to the caller, which returns it to the Raft layer:
// folding it into "absent" would overwrite the holder and report
// ResultStored, and because such a fault is LOCAL to one replica, replicas
// whose reads succeeded would decline the same entry this one stored and the
// group would diverge from an identical log.
//
// It exists as a helper because the base-KV and MVCC conditional puts must
// classify identically. They did not: the base-KV handler was corrected first
// and the MVCC one kept reading every error as absence, which is exactly the
// drift a shared helper prevents.
func (s *PebbleStateMachine) keyIsAbsentInBatch(batch *pebble.Batch, key []byte) (bool, error) {
	if _, err := s.getKeyInBatch(batch, key); err != nil {
		var notFound *kv.KeyNotFoundError
		if errors.As(err, &notFound) {
			return true, nil
		}
		return false, err
	}
	return false, nil
}

// getKeyInBatch retrieves a key's value as the apply batch sees it: the
// batch's own uncommitted writes layered over the database. Every read taken
// while applying entries must go through here, so that an entry observes the
// writes of the entries the apply loop packed ahead of it in the same batch.
// Reading the database directly would make that packing — which is decided by
// each node's local timing — visible in the resulting state.
func (s *PebbleStateMachine) getKeyInBatch(batch *pebble.Batch, key []byte) ([]byte, error) {
	// Backstop: every caller (CAS, CAD, OpGuarded's reader) already checks
	// ReservedKeyRefusal on this exact key before reaching here, but the
	// check belongs on the read itself too, not only at each call site, so
	// a future caller that forgets it fails closed rather than silently
	// reading the raw table.
	if statemachine.IsReservedKey(key) {
		return nil, &kv.KeyNotFoundError{Key: string(key)}
	}
	val, closer, err := batch.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, &kv.KeyNotFoundError{Key: string(key)}
		}
		return nil, &ReadError{Key: string(key), Err: err}
	}
	defer func() { _ = closer.Close() }()

	cp := make([]byte, len(val))
	copy(cp, val)
	return cp, nil
}

// pebbleLeaseWriter stages lease-table mutations into the apply batch, so a
// key's lease binding commits atomically with the write that changed it.
type pebbleLeaseWriter struct {
	batch *pebble.Batch
}

// Set stages key = value.
func (w pebbleLeaseWriter) Set(key, value []byte) error {
	return w.batch.Set(key, value, pebble.Sync)
}

// Delete stages the removal of key.
func (w pebbleLeaseWriter) Delete(key []byte) error {
	return w.batch.Delete(key, pebble.Sync)
}

// bindLease records, in the apply batch and the lessor, that key's newly
// written value names leaseID (lease.NoLease for none, which is also what a
// delete records). Every write path calls it, so a key always belongs to the
// lease of its latest value and to no other.
//
// With no lessor there is nothing to bind: a write naming a lease was already
// refused by statemachine.LeaseRefusal before it staged anything.
func (s *PebbleStateMachine) bindLease(batch *pebble.Batch, key []byte, leaseID int64) error {
	if s.lessor == nil {
		return nil
	}
	return s.lessor.Bind(pebbleLeaseWriter{batch: batch}, key, leaseID)
}

// leaseOf returns the lease key is bound to, or lease.NoLease.
func (s *PebbleStateMachine) leaseOf(key []byte) int64 {
	if s.lessor == nil {
		return lease.NoLease
	}
	return s.lessor.LeaseOf(key)
}

// watchPrevKV returns key's value as the apply batch sees it, with the lease
// it is bound to, for a watch notification's previous value. It returns nil
// when there is no watch hub to notify or the key is absent.
func (s *PebbleStateMachine) watchPrevKV(batch *pebble.Batch, key []byte) *qrdbkv.KeyValue {
	if s.hub == nil {
		return nil
	}
	val, err := s.getKeyInBatch(batch, key)
	if err != nil {
		return nil
	}
	return &qrdbkv.KeyValue{Key: key, Value: val, LeaseID: s.leaseOf(key)}
}

// Compile-time assertions.
var (
	_ lease.Writer        = pebbleLeaseWriter{}
	_ sm.DiskStateMachine = (*PebbleStateMachine)(nil)
	_ sm.Hasher           = (*PebbleStateMachine)(nil)
	_ sm.NALookup         = (*PebbleStateMachine)(nil)
)
