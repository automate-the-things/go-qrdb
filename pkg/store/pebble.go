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
	"math"
	"slices"
	"sort"
	"strconv"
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

	// batchBound records, by index name, the indexes the running Update
	// built in its apply batch (bindIndex); the records end with the Update,
	// committed or abandoned (unbindIndexes).
	batchBound map[string]boundIndex

	// resyncErr is set when an Update that did not commit could not roll the
	// lessor back to the lease table in committed storage (resyncLogs): the
	// leases in memory no longer match it, so every later Update is refused
	// with it until a reopen or a snapshot recovery rebuilds them.
	resyncErr error

	// revisedRebuilds holds, for the running Update, the name of each index
	// an entry of it creates by the value-ordered path of the revised form
	// (bindRevisedRebuilds), so the index writes of the entries before that
	// create are staged in the apply batch it commits atomically
	// (go-qrdb#2677).
	revisedRebuilds map[string]bool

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
	// applyingAdm is the admission of the update in progress, set and
	// cleared with applying; applyingIndexes is s.indexes as that update
	// calls them, each under applyingAdm (updateIndexes), built on first use
	// and dropped whenever the update creates or drops an index;
	// applyingIndexesBatch is the batch those views read and write, and
	// applyingIndexesOf the s.indexes entries they are views of, so a change
	// to s.indexes the handler did not announce rebuilds them too.
	applyingAdm          *pebbleStorage.Admission
	applyingIndexes      map[string]index.Index
	applyingIndexesBatch *pebble.Batch
	applyingIndexesOf    map[string]index.Index
	// applyingUndo reverts, last first, each change the update in progress
	// made to the index maps, run when the update fails so the maps keep
	// naming what storage holds; applyingCommitted runs once the update's
	// batch has committed (an index the update replaced or dropped is closed
	// only then). Both are set and cleared with applying (stageIndexChange).
	applyingUndo      []func()
	applyingCommitted []func()

	// abandonedBuilds are the key ranges of fresh index creates that
	// committed backfill chunks and then did not publish (refused by a seal,
	// failed, or undone with their update) and whose clear could not run
	// then. clearAbandonedBuilds removes them under a writable admission
	// before the next update stages anything and before a hash or snapshot
	// reads storage, so neither ever includes an unpublished build. Guarded
	// by mu.
	abandonedBuilds []abandonedBuild

	// replacing keeps direct calls to an index out of its key range while
	// an in-place replacement holds it emptied or partly rebuilt: from the
	// replacement's start until the update publishing it commits, or until
	// clearAbandonedBuilds puts the replaced entries back (replaceLocks).
	replacing replaceLocks

	// recoveryHeld names the indexes a snapshot recovery that failed after
	// clearing storage left held (holdRecoveryRanges): their old handles
	// would read the cleared range, so direct calls to them stay refused
	// until a recovery installs a snapshot and restores the indexes, or a
	// reopen rebuilds them from storage. Guarded by mu.
	recoveryHeld []string

	// recoveryFailed is set from the clear of a snapshot recovery until one
	// succeeds or a reopen rebuilds the state from storage: storage then
	// holds neither the old state nor the snapshot's, so every read, hash,
	// snapshot and Update of the store is refused
	// (recoveryIncompleteError). Guarded by mu.
	recoveryFailed bool

	// applyingDropped names the indexes the update in progress dropped,
	// in applyingDroppedBatch, its batch (droppedInUpdate); set and cleared
	// with applying.
	applyingDropped      map[string]struct{}
	applyingDroppedBatch *pebble.Batch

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
		protocol.OpBatch:              pebbleHandleBatch,
		protocol.OpTransaction:        pebbleHandleTransaction,
		protocol.OpCompareAndDelete:   pebbleHandleCompareAndDelete,
		protocol.OpCompareAndSwap:     pebbleHandleCompareAndSwap,
		protocol.OpSwapErasingHistory: pebbleHandleSwapErasingHistory,
		protocol.OpGuarded:            pebbleHandleGuarded,
		protocol.OpIndexedWrite:       pebbleHandleIndexedWrite,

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

// pebbleHandleIndexedWrite applies an OpIndexedWrite entry: the inner command,
// through the body it shares with the command alone, under the form's index
// rules (see protocol.OpIndexedWrite). The unique indexes in scope are checked
// before anything is staged, the key's index entries move in batch with the
// record, and the strict mark of an index in scope stays, because the index
// still holds every record of its scope. The value the key held is read
// through batch, and a read that fails stops the apply: a replica must not
// decide the write on a value it could not read.
func pebbleHandleIndexedWrite(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	inner, err := protocol.DecodeIndexedWrite(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	switch inner[0] {
	case kv.OpPut:
		// A base KV body decodes the whole command (see dispatch).
		return s.putBaseKV(batch, inner, true)
	case protocol.OpCompareAndSwap:
		return s.swap(batch, inner[1:], true)
	case protocol.OpMVCCPut:
		return s.putMVCC(batch, inner[1:], true)
	case protocol.OpMVCCPutIfAbsent:
		return s.putMVCCIfAbsent(batch, inner[1:], true)
	case protocol.OpMVCCDelete:
		return s.deleteMVCC(batch, inner[1:], true)
	}
	return sm.Result{}, nil, &protocol.UnknownOpError{Op: inner[0]}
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

// beforeCommitHook, when set by a test, runs in Update after the staged
// writes and the seal check, immediately before the admission's commit-time
// write check. Nil in production.
var beforeCommitHook func()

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

// indexAdmittedHook, when set by a test, runs in indexGate.Enter right after
// a direct index call is admitted and before it reads. Nil in production.
var indexAdmittedHook func()

// backfillEntryHook, when set by a test, runs in backfillIndex before each
// entry it inserts. Nil in production.
var backfillEntryHook func()

// rescopeScanHook, when set by a test, runs as a unique rescope's duplicate
// scan begins. Nil in production.
var rescopeScanHook func()

// indexDeleteStagedHook, when set by a test, runs in updateIndexesOnWrite
// right after an overwrite's Delete of the old index entry. Nil in
// production.
var indexDeleteStagedHook func()

// indexCreateHook, when set by a test, runs as pebbleHandleIndexCreate
// begins, with the name it creates and the update batch it applies in,
// before it reads or stages anything. Nil in production.
var indexCreateHook func(name string, batch *pebble.Batch)

// backfillSealStride is how many keys an index-create backfill reads
// between two re-checks of the create's admission.
const backfillSealStride = 64

// backfillChunkKeys is how many index entries a create of a new index
// stages in one chunk before it commits the chunk in a
// Pebble batch of its own and starts the next, so no backfill, however
// large the index, holds more than one chunk of entries in memory or in the
// update batch. A variable only so tests can build many chunks from a few
// records; production never changes it.
var backfillChunkKeys = 1024

// backfillChunkHook, when set by a test, runs in a create of a new index
// with each chunk just before it commits, and with the
// update batch the create publishes in. Nil in production.
var backfillChunkHook func(chunk, update *pebble.Batch)

// abandonedBuildClearedHook, when set by a test, runs in
// clearAbandonedBuilds right after the deletion of one abandoned build's
// range commits. Nil in production.
var abandonedBuildClearedHook func(name string)

// abandonedBuildClearFailHook, when set by a test, runs in
// clearAbandonedBuilds after the admission's write check and before one
// abandoned build's undo; an error it returns stands for a storage failure
// of that undo. Nil in production.
var abandonedBuildClearFailHook func(name string) error

// recoverBuildsHook, when set by a test, runs in Open right before
// recoverAbandonedBuilds. Nil in production.
var recoverBuildsHook func()

// settledHook, when set by a test, runs in rlockSettled between its
// cleanup and its read lock. Nil in production.
var settledHook func()

// indexGate admits a direct call to an index the store created: one
// admission of the store's seal watch spans the call's whole database
// access, so a call made once the quiesce gate has closed is refused, and a
// seal's drain waits for a call admitted before it. Calls the store makes
// inside its own admitted Update or Lookup go through the index's Admitted
// view instead (admittedIndex) and take no second admission.
//
// A direct call also holds the read side of the index's replace lock
// (replaceLocks) for its whole access, so an in-place replacement of the
// index never empties the range under it, and a call while one holds the
// range emptied or partly rebuilt (in flight, or abandoned and not yet put
// back) never reads or writes it, nor the range of an index whose name
// the replaced name prefixes: the gate first puts an abandoned build back
// (trySettle), refuses with the barrier's or the storage's error when that
// fails, and with an *indexReplacingError when a replacement still holds
// the range.
type indexGate struct {
	w    *pebbleStorage.SealWatch
	s    *PebbleStateMachine
	name string
}

// Enter admits one index call (see pebbleindex.Gate).
func (g indexGate) Enter() (pebbleindex.Pass, error) {
	unlock := func() {}
	if g.s != nil {
		var ok bool
		if unlock, ok = g.s.replacing.enter(g.name); !ok {
			// The seal refusal or the storage failure that kept the
			// replaced entries from coming back is the call's answer;
			// only a replacement still holding the range refuses as one.
			if err := g.s.trySettle(); err != nil {
				return nil, err
			}
			if unlock, ok = g.s.replacing.enter(g.name); !ok {
				return nil, &indexReplacingError{Name: g.name}
			}
		}
	}
	adm, err := g.w.Admit()
	if err != nil {
		unlock()
		return nil, err
	}
	if indexAdmittedHook != nil {
		indexAdmittedHook()
	}
	return &gatePass{Admission: adm, unlock: unlock}, nil
}

// gatePass is a direct index call's pass: its seal admission and its hold
// on the index's replace lock, both released once by Done.
type gatePass struct {
	*pebbleStorage.Admission
	unlock func()
	once   sync.Once
}

// Done ends the admission and releases the replace lock.
func (p *gatePass) Done() {
	p.once.Do(func() {
		p.Admission.Done()
		p.unlock()
	})
}

// recoveryIncompleteError refuses a read or an Update of a store whose last
// snapshot recovery failed after it cleared the data (recoveryFailed). A
// recovery that succeeds, or a reopen, ends the refusal.
type recoveryIncompleteError struct{}

func (*recoveryIncompleteError) Error() string {
	return "qrdb/store: a snapshot recovery did not complete; the store serves nothing until one succeeds"
}

// indexReplacingError refuses a direct call to index Name while an
// in-place replacement holds its key range emptied or partly rebuilt: one
// in flight in an update, or one a seal or a failure abandoned whose
// replaced entries are not back yet. The call is refused before it reads
// or writes anything; it can be retried once the update ends, or once the
// barrier admits the undo (any later update, hash or snapshot runs it).
type indexReplacingError struct {
	Name string
}

func (e *indexReplacingError) Error() string {
	return fmt.Sprintf("qrdb/store: index %q: an in-place replacement holds its entries", e.Name)
}

// replaceLocks records the index names an in-place replacement holds and
// the direct calls in flight. A replacement holds its name (hold) before
// it empties the name's key range, waiting for every direct call in
// flight whose index's key range intersects that range -- a call to the
// name itself, or to an index whose name the replaced name prefixes, as
// "a:b" under "a" -- and keeps it until the update publishing the
// replacement commits or the replaced entries are back (release). A
// direct call enters (enter) without waiting, and only while no held name's
// key range intersects its own index's. hold and release run under the
// store's mu held for writing; each name is held and released once. Both
// maps hold only names in use: a name is forgotten when its last call
// returns or its hold is released, so the registry stays bounded by the
// calls and replacements in flight, whatever names the store has used.
type replaceLocks struct {
	mu      sync.Mutex
	drained *sync.Cond
	held    map[string]struct{}
	calls   map[string]int
}

// replaceRangesOverlap reports whether the key ranges of the indexes named
// a and b intersect (pebbleindex.KeyRange).
func replaceRangesOverlap(a, b string) bool {
	as, ae := pebbleindex.KeyRange(a)
	bs, be := pebbleindex.KeyRange(b)
	return bytes.Compare(as, be) < 0 && bytes.Compare(bs, ae) < 0
}

// init readies r's maps and condition. The CALLER MUST HOLD r.mu.
func (r *replaceLocks) init() {
	if r.held == nil {
		r.held, r.calls = make(map[string]struct{}), make(map[string]int)
		r.drained = sync.NewCond(&r.mu)
	}
}

// callsInRange reports whether a direct call in flight reaches the key
// range of index name. The CALLER MUST HOLD r.mu.
func (r *replaceLocks) callsInRange(name string) bool {
	for called := range r.calls {
		if replaceRangesOverlap(called, name) {
			return true
		}
	}
	return false
}

// hold holds name unless it is held already, refusing every direct call
// whose key range intersects name's from here on, and waits for those in
// flight. It reports whether it held name, false when name was held
// already.
func (r *replaceLocks) hold(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.init()
	if _, ok := r.held[name]; ok {
		return false
	}
	r.held[name] = struct{}{}
	for r.callsInRange(name) {
		r.drained.Wait()
	}
	return true
}

// release releases name if hold held it.
func (r *replaceLocks) release(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.held, name)
}

// enter admits a direct call to index name unless a held name's key range
// intersects name's, and returns the call's exit.
func (r *replaceLocks) enter(name string) (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.init()
	for held := range r.held {
		if replaceRangesOverlap(held, name) {
			return nil, false
		}
	}
	r.calls[name]++
	return func() { r.exit(name) }, true
}

// exit ends one direct call to index name that enter admitted, waking a
// hold waiting for it.
func (r *replaceLocks) exit(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.calls[name]--; r.calls[name] <= 0 {
		delete(r.calls, name)
	}
	r.drained.Broadcast()
}

// trySettle puts back the abandoned builds recorded, as
// settleAbandonedBuilds does, when s.mu is free; it never waits for it,
// so a direct index call made under s.mu, or during an update, refuses
// rather than deadlocks. It returns the barrier's refusal of the cleanup's
// admission, or the cleanup's own failure, which leaves the builds
// recorded and their names held; it returns nil when s.mu is busy or
// nothing is recorded.
func (s *PebbleStateMachine) trySettle() error {
	if !s.mu.TryLock() {
		return nil
	}
	defer s.mu.Unlock()
	if s.db == nil || len(s.abandonedBuilds) == 0 {
		return nil
	}
	adm, err := s.seals.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	return s.clearAbandonedBuilds(adm)
}

// Issued reports whether pass is a live admission of g's watch (see
// pebbleindex.Gate): a store Update's or Lookup's own, under which the
// index then runs that operation's calls. Any other pass, and one whose
// Done has run, is not: its calls enter the gate.
func (g indexGate) Issued(pass pebbleindex.Pass) bool {
	adm, ok := pass.(*pebbleStorage.Admission)
	return ok && adm.LiveOf(g.w)
}

// admittedIndex returns idx as a call inside the operation adm admitted
// makes it: a store-created index's view under adm, which takes no
// admission of its own (one a gate closing while adm drains would refuse)
// while adm is live, and reads through and writes into batch, the
// operation's indexed batch, when batch is not nil; any other index
// unchanged.
func admittedIndex(idx index.Index, adm *pebbleStorage.Admission, batch *pebble.Batch) index.Index {
	p, ok := idx.(*pebbleindex.Index)
	if !ok {
		return idx
	}
	var pass pebbleindex.Pass
	if adm != nil {
		pass = adm
	}
	return p.Admitted(pass, batch)
}

// indexAdmission returns the admission an index handler runs under: the
// update in progress's, whose release is Update's own, or, for a handler
// called outside an update, one of its own that release ends.
func (s *PebbleStateMachine) indexAdmission() (*pebbleStorage.Admission, func(), error) {
	if s.applying != nil {
		return s.applyingAdm, func() {}, nil
	}
	adm, err := s.seals.Admit()
	if err != nil {
		return nil, nil, err
	}
	return adm, adm.Done, nil
}

// updateIndexes returns s.indexes as a handler writing into batch calls
// them: each under the update's admission (admittedIndex), reading through
// batch and staging its writes into it, so an index entry commits, or is
// dropped, with the record and lastApplied it belongs to. Outside an update
// and without a batch it is s.indexes itself.
func (s *PebbleStateMachine) updateIndexes(batch *pebble.Batch) map[string]index.Index {
	if s.applying == nil && batch == nil {
		return s.indexes
	}
	if s.applyingIndexes == nil || s.applyingIndexesBatch != batch || !sameIndexSet(s.applyingIndexesOf, s.indexes) {
		m := make(map[string]index.Index, len(s.indexes))
		of := make(map[string]index.Index, len(s.indexes))
		for name, idx := range s.indexes {
			m[name] = admittedIndex(idx, s.applyingAdm, batch)
			of[name] = idx
		}
		s.applyingIndexes, s.applyingIndexesBatch, s.applyingIndexesOf = m, batch, of
	}
	return s.applyingIndexes
}

// sameIndexSet reports whether the index set of reaches by name the very
// indexes cur does, so views built over of still serve cur: an index
// created, replaced or dropped since -- by a handler that dropped the views
// or by any other change to s.indexes -- makes it false.
func sameIndexSet(of, cur map[string]index.Index) bool {
	if len(of) != len(cur) {
		return false
	}
	for name, idx := range cur {
		if prev, ok := of[name]; !ok || prev != idx {
			return false
		}
	}
	return true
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
	// in, not lost until it is created again (go-qrdb#2601). An index
	// without a record that this instance kept from before a Close is bound
	// to the database just opened, unless the log replays from its start
	// (nothing applied, as after a snapshot recovery that failed once
	// storage was cleared): then the replay creates it again.
	err = s.rebindIndexes(lastApplied == 0)
	if err == nil {
		err = s.restoreIndexes()
	}
	if err != nil {
		s.seals.Close()
		_ = s.db.Close()
		s.db = nil
		s.ts = nil
		s.reader = nil
		return 0, &OpenError{Dir: initialDir, Err: err}
	}
	// The lessor and the index set are now the ones committed storage
	// defines, which is what a failed rollback refused Updates until
	// (resyncLogs): a reopen of the same instance serves Updates again, as a
	// fresh instance would.
	s.resyncErr = nil

	// A fresh index build left unpublished by a crash or a close mid-update
	// still holds the chunks it committed; they are cleared before any
	// update, hash or snapshot reads storage. The scan below records them
	// again from their markers, and holds their names again. The names a
	// failed snapshot recovery held are released too: the indexes are
	// rebuilt from this storage, and no handle from before reads it.
	s.forgetAbandonedBuilds()
	s.releaseNames(s.recoveryHeld)
	s.recoveryHeld = nil
	s.recoveryFailed = false
	if recoverBuildsHook != nil {
		recoverBuildsHook()
	}
	if err := s.recoverAbandonedBuilds(); err != nil {
		s.seals.Close()
		_ = s.db.Close()
		s.db = nil
		s.ts = nil
		s.reader = nil
		return 0, &OpenError{Dir: initialDir, Err: err}
	}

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

// resyncLessor rolls the attached lessor, if any, back to the lease table
// persisted in the database after an Update that did not commit, reading
// for adm. Unlike restoreLessor it keeps the deadline and pending checkpoint
// of every lease the failed batch left unchanged (lease.Lessor.Resync). The
// CALLER MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) resyncLessor(adm *pebbleStorage.Admission) error {
	if s.lessor == nil {
		return nil
	}
	return s.lessor.Resync(s.reader.Admitted(adm))
}

// abandonBuild records a fresh create of index name
// that committed backfill chunks and will not publish, and clears it at
// once when adm still writes. A range it cannot clear now (a sealed
// barrier) stays recorded for clearAbandonedBuilds, which every later
// update, hash and snapshot runs first. The CALLER MUST HOLD s.mu for
// writing.
func (s *PebbleStateMachine) abandonBuild(name string, adm *pebbleStorage.Admission) {
	s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: name})
	// An error leaves the range recorded; the next update, hash or
	// snapshot clears it before it stages or reads anything, or refuses.
	_ = s.clearAbandonedBuilds(adm)
}

// clearAbandonedBuilds deletes every recorded abandoned build range under
// adm, refusing with adm's error when it no longer writes before any of
// the deletions. A range is
// forgotten only once its deletion is written. The CALLER MUST HOLD s.mu
// for writing.
func (s *PebbleStateMachine) clearAbandonedBuilds(adm *pebbleStorage.Admission) error {
	if len(s.abandonedBuilds) == 0 {
		return nil
	}
	for len(s.abandonedBuilds) > 0 {
		// Each deletion is its own commit: a seal that begins during one
		// refuses the next (adm.Writable right before each commit).
		if err := adm.Writable(); err != nil {
			return err
		}
		r := s.abandonedBuilds[0]
		var err error
		if abandonedBuildClearFailHook != nil {
			err = abandonedBuildClearFailHook(r.name)
		}
		if err == nil {
			err = clearIndexBuild(s.db, adm, r.name)
		}
		if err != nil {
			return &WriteError{Err: &abandonedBuildClearError{Name: r.name, Err: err}}
		}
		s.abandonedBuilds = s.abandonedBuilds[1:]
		s.replacing.release(r.name)
		if abandonedBuildClearedHook != nil {
			abandonedBuildClearedHook(r.name)
		}
	}
	return nil
}

// forgetAbandonedBuilds drops the recorded abandoned builds without
// clearing them, before they are recorded again from storage (Open), and
// releases their names, so no direct call stays refused for a build no
// cleanup will process. A snapshot recovery drops them the same way but
// keeps their names held until it returns (dropAbandonedBuilds). The CALLER MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) forgetAbandonedBuilds() {
	s.releaseNames(s.dropAbandonedBuilds())
}

// dropAbandonedBuilds drops the recorded abandoned builds without clearing
// or releasing them, and returns their names, which stay held until the
// caller releases them (releaseNames). The CALLER MUST HOLD s.mu for
// writing.
func (s *PebbleStateMachine) dropAbandonedBuilds() []string {
	names := make([]string, 0, len(s.abandonedBuilds))
	for _, b := range s.abandonedBuilds {
		names = append(names, b.name)
	}
	s.abandonedBuilds = nil
	return names
}

// releaseNames releases each of names from the replace registry.
func (s *PebbleStateMachine) releaseNames(names []string) {
	for _, name := range names {
		s.replacing.release(name)
	}
}

// settleAbandonedBuilds clears the recorded abandoned build ranges, if
// any, under an admission of its own, before a hash or a snapshot reads
// storage: neither may include the entries of an index no update
// published. It takes s.mu for writing.
func (s *PebbleStateMachine) settleAbandonedBuilds() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil || len(s.abandonedBuilds) == 0 {
		return nil
	}
	adm, err := s.seals.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	return s.clearAbandonedBuilds(adm)
}

// rlockSettled takes s.mu for reading with no abandoned build recorded:
// it clears the recorded ranges (settleAbandonedBuilds) and takes the read
// lock, and starts over when an update recorded another between the two.
// A build is recorded under s.mu for writing in the same critical section
// that leaves its chunks unpublished, so while the read lock is held with
// none recorded, storage holds no entry of an unpublished index: a hash,
// a snapshot or a state digest taken under it never includes one. On a
// closed store it returns holding the read lock with the builds still
// recorded; the caller's closed check refuses it. On an error it holds no
// lock.
func (s *PebbleStateMachine) rlockSettled() error {
	for {
		if err := s.settleAbandonedBuilds(); err != nil {
			return err
		}
		if settledHook != nil {
			settledHook()
		}
		s.mu.RLock()
		// A closed store keeps its abandoned builds recorded for the
		// recovery on reopen, and settleAbandonedBuilds clears nothing on
		// it: the caller, holding the read lock, refuses the closed store
		// (NotOpenError) rather than this loop retrying for ever.
		if len(s.abandonedBuilds) == 0 || s.db == nil {
			return nil
		}
		s.mu.RUnlock()
	}
}

// indexBuildMarkerPrefix prefixes the node-local marker of a fresh index
// build in progress (indexBuildMarkerKey): a \x00 key outside every
// replicated table, so neither a hash nor a snapshot reads it.
const indexBuildMarkerPrefix = "\x00__qrdb_index_build__/"

// indexBuildMarkerKey is the marker of a fresh build of index name.
func indexBuildMarkerKey(name string) []byte {
	return []byte(indexBuildMarkerPrefix + name)
}

// beginIndexBuild clears the key range [start, end) of index name and
// records the build's marker in one commit, before the build commits any
// chunk of its own.
func beginIndexBuild(db *pebble.DB, name string, start, end []byte) error {
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.DeleteRange(start, end, nil); err != nil {
		return err
	}
	if err := b.Set(indexBuildMarkerKey(name), nil, nil); err != nil {
		return err
	}
	return b.Commit(pebble.NoSync)
}

// indexBackupPrefix prefixes the node-local copy of the entries an
// in-place replacement of an index replaces (indexBackupRange): a \x00 key
// outside every replicated table, as the build marker is, so neither a
// hash nor a snapshot reads it.
const indexBackupPrefix = "\x00__qrdb_index_backup__/"

// A fresh build's marker is empty. A replacement's marker
// (beginIndexReplace) says how far it got, so its undo (clearIndexBuild)
// knows whether the live key range still holds the replaced entries.
var (
	// markerBackingUp: the replaced entries still stand in the live range
	// while they are copied to their backup; the undo drops the copy.
	markerBackingUp = []byte("b")
	// markerReplaced: the copy is whole and the live range holds the
	// replacement's chunks; the undo puts the copy back.
	markerReplaced = []byte("r")
)

// indexBackupRange is the key range holding the backup of the key range
// of index name: every key of KeyRange(name) under indexBackupPrefix.
func indexBackupRange(name string) (start, end []byte) {
	ls, le := pebbleindex.KeyRange(name)
	return append([]byte(indexBackupPrefix), ls...), append([]byte(indexBackupPrefix), le...)
}

// commitIndexBuildBatch builds a batch with fill and commits it once adm
// still writes.
func commitIndexBuildBatch(db *pebble.DB, adm *pebbleStorage.Admission, opts *pebble.WriteOptions, fill func(b *pebble.Batch) error) error {
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := fill(b); err != nil {
		return err
	}
	if err := adm.Writable(); err != nil {
		return err
	}
	return b.Commit(opts)
}

// copyRangeChunked copies every key committed storage holds in
// [start, end) to rekey(key), committing at most backfillChunkKeys keys
// at a time, each commit once adm still writes, so the memory a copy holds
// stays bounded however many keys the range holds.
func copyRangeChunked(db *pebble.DB, adm *pebbleStorage.Admission, start, end []byte, rekey func([]byte) []byte) error {
	if err := adm.Readable(); err != nil {
		return err
	}
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	commit := func() error {
		if b.Empty() {
			return nil
		}
		if err := adm.Writable(); err != nil {
			return err
		}
		if err := b.Commit(pebble.NoSync); err != nil {
			return err
		}
		b.Reset()
		return nil
	}
	for iter.First(); iter.Valid(); iter.Next() {
		v, err := iter.ValueAndErr()
		if err != nil {
			return err
		}
		if err := b.Set(rekey(iter.Key()), v, nil); err != nil {
			return err
		}
		if int(b.Count()) >= backfillChunkKeys {
			if err := commit(); err != nil {
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		return err
	}
	return commit()
}

// beginIndexReplace starts an in-place replacement of index name: it
// marks the build backing up, copies the entries committed storage holds
// in the index's key range to their backup (indexBackupRange) in bounded
// chunks, then clears the range and marks the build replaced in one
// commit, so the replacement's chunks build into an empty range while the
// replaced entries stay in storage until the update publishing the
// replacement commits, or the undo puts them back (clearIndexBuild).
// begun reports whether the marker was committed: from then on a failure
// abandons the build (abandonBuild).
func beginIndexReplace(db *pebble.DB, adm *pebbleStorage.Admission, name string) (begun bool, err error) {
	start, end := pebbleindex.KeyRange(name)
	bs, be := indexBackupRange(name)
	marker := indexBuildMarkerKey(name)
	if err := commitIndexBuildBatch(db, adm, pebble.NoSync, func(b *pebble.Batch) error {
		if err := b.DeleteRange(bs, be, nil); err != nil {
			return err
		}
		return b.Set(marker, markerBackingUp, nil)
	}); err != nil {
		return false, err
	}
	if err := copyRangeChunked(db, adm, start, end, func(k []byte) []byte {
		return append([]byte(indexBackupPrefix), k...)
	}); err != nil {
		return true, err
	}
	return true, commitIndexBuildBatch(db, adm, pebble.NoSync, func(b *pebble.Batch) error {
		if err := b.DeleteRange(start, end, nil); err != nil {
			return err
		}
		return b.Set(marker, markerReplaced, nil)
	})
}

// indexBuildMarker reads the marker of a build of index name: nil for a
// fresh build's, or for none.
func indexBuildMarker(db *pebble.DB, name string) ([]byte, error) {
	v, closer, err := db.Get(indexBuildMarkerKey(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = closer.Close() }()
	return bytes.Clone(v), nil
}

// clearIndexBuild undoes an abandoned build of index name under adm. A
// fresh build's key range (KeyRange of name) and marker are deleted in one
// commit. An in-place replacement still backing up keeps the live range,
// which holds the replaced entries, and drops the backup with the marker;
// one that replaced the range clears it, copies the backup back in bounded
// chunks, and drops the backup with the marker in the last commit, so an
// undo a seal interrupts starts over from the whole backup.
func clearIndexBuild(db *pebble.DB, adm *pebbleStorage.Admission, name string) error {
	start, end := pebbleindex.KeyRange(name)
	bs, be := indexBackupRange(name)
	marker, err := indexBuildMarker(db, name)
	if err != nil {
		return err
	}
	switch {
	case bytes.Equal(marker, markerReplaced):
		if err := commitIndexBuildBatch(db, adm, pebble.NoSync, func(b *pebble.Batch) error {
			return b.DeleteRange(start, end, nil)
		}); err != nil {
			return err
		}
		if err := copyRangeChunked(db, adm, bs, be, func(k []byte) []byte {
			return k[len(indexBackupPrefix):]
		}); err != nil {
			return err
		}
		start, end = bs, be
	case bytes.Equal(marker, markerBackingUp):
		start, end = bs, be
	}
	return commitIndexBuildBatch(db, adm, pebble.Sync, func(b *pebble.Batch) error {
		if err := b.DeleteRange(start, end, nil); err != nil {
			return err
		}
		return b.Delete(indexBuildMarkerKey(name), nil)
	})
}

// replacesInPlace reports whether a replacement of index name, applied in
// the update staging batch, can build in place (beginIndexReplace) rather
// than in the batch: committed storage holds the marker of no other build
// of the update whose key range overlaps it (the undo of one would erase
// or restore the other's entries), and batch holds no write in the index's
// key range, or only point writes it drops (dropBatchRange): an earlier
// write of the update maintaining the replaced index, left in the batch,
// would land over the rebuilt entries when the batch commits, a deletion
// erasing one.
// batchTouchesRange reports whether batch holds any mutation of a key in
// [start, end): a set, a point deletion or a range deletion overlapping it.
// It reads the batch's records rather than an iterator over it, which
// hides a deletion's tombstone: a staged deletion of a key the build then
// writes in place would erase the rebuilt entry when the batch commits.
// A record it cannot place (a range key) counts as touching the range.
func batchTouchesRange(batch *pebble.Batch, start, end []byte) (bool, error) {
	r := batch.Reader()
	for {
		kind, ukey, value, ok, err := r.Next()
		if err != nil {
			return false, fmt.Errorf("read the update batch: %w", err)
		}
		if !ok {
			return false, nil
		}
		switch kind {
		case pebble.InternalKeyKindLogData:
			continue
		case pebble.InternalKeyKindRangeDelete:
			if bytes.Compare(ukey, end) < 0 && bytes.Compare(start, value) < 0 {
				return true, nil
			}
		case pebble.InternalKeyKindRangeKeySet, pebble.InternalKeyKindRangeKeyUnset, pebble.InternalKeyKindRangeKeyDelete:
			return true, nil
		default:
			if bytes.Compare(start, ukey) <= 0 && bytes.Compare(ukey, end) < 0 {
				return true, nil
			}
		}
	}
}

// dropBatchRange rewrites batch without its point writes in [start, end),
// keeping every other record in order, and reports whether it did. It
// leaves batch as it was and reports false when the batch holds a record
// it cannot split or carry over (a range deletion overlapping the range, a
// range key, an ingestion): the caller then stages its clear in the batch,
// after them.
func dropBatchRange(db *pebble.DB, batch *pebble.Batch, start, end []byte) (bool, error) {
	kept := db.NewBatch()
	defer func() { _ = kept.Close() }()
	r := batch.Reader()
	for {
		kind, ukey, value, ok, err := r.Next()
		if err != nil {
			return false, fmt.Errorf("read the update batch: %w", err)
		}
		if !ok {
			break
		}
		inRange := bytes.Compare(start, ukey) <= 0 && bytes.Compare(ukey, end) < 0
		switch kind {
		case pebble.InternalKeyKindLogData:
			// The batch reader returns a log record's payload as its key.
			err = kept.LogData(ukey, nil)
		case pebble.InternalKeyKindRangeDelete:
			if bytes.Compare(ukey, end) < 0 && bytes.Compare(start, value) < 0 {
				return false, nil
			}
			err = kept.DeleteRange(ukey, value, nil)
		case pebble.InternalKeyKindSet:
			if !inRange {
				err = kept.Set(ukey, value, nil)
			}
		case pebble.InternalKeyKindDelete:
			if !inRange {
				err = kept.Delete(ukey, nil)
			}
		case pebble.InternalKeyKindSingleDelete:
			if !inRange {
				err = kept.SingleDelete(ukey, nil)
			}
		case pebble.InternalKeyKindMerge:
			if !inRange {
				err = kept.Merge(ukey, value, nil)
			}
		case pebble.InternalKeyKindDeleteSized:
			if !inRange {
				// The record holds the deleted value's length plus the
				// key's, and DeleteSized adds the key's length itself.
				size, n := binary.Uvarint(value)
				if n <= 0 || n != len(value) || size < uint64(len(ukey)) || size-uint64(len(ukey)) > math.MaxUint32 {
					return false, nil
				}
				err = kept.DeleteSized(ukey, uint32(size-uint64(len(ukey))), nil)
			}
		default:
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("copy the update batch: %w", err)
		}
	}
	batch.Reset()
	if err := batch.Apply(kept, nil); err != nil {
		return false, fmt.Errorf("rewrite the update batch: %w", err)
	}
	return true, nil
}

func replacesInPlace(db *pebble.DB, batch *pebble.Batch, adm *pebbleStorage.Admission, name string) (bool, error) {
	start, end := pebbleindex.KeyRange(name)
	touched, err := batchTouchesRange(batch, start, end)
	if err != nil {
		return false, err
	}
	if err := adm.Readable(); err != nil {
		return false, err
	}
	lo := []byte(indexBuildMarkerPrefix)
	hi := append([]byte(indexBuildMarkerPrefix[:len(indexBuildMarkerPrefix)-1]), indexBuildMarkerPrefix[len(indexBuildMarkerPrefix)-1]+1)
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return false, err
	}
	overlap := false
	for iter.First(); iter.Valid() && !overlap; iter.Next() {
		ms, me := pebbleindex.KeyRange(string(iter.Key()[len(lo):]))
		overlap = bytes.Compare(ms, end) < 0 && bytes.Compare(start, me) < 0
	}
	if err := errors.Join(iter.Error(), iter.Close()); err != nil {
		return false, err
	}
	if overlap {
		return false, adm.Readable()
	}
	if touched {
		// The replacement clears the whole key range: the writes earlier
		// entries of the update staged in it (the maintenance of the index
		// it replaces) would be erased by that clear at commit, so they are
		// dropped from the batch now, and the build goes in place with its
		// memory bounded, instead of staging every rebuilt entry.
		if dropped, err := dropBatchRange(db, batch, start, end); err != nil || !dropped {
			return false, err
		}
	}
	return true, adm.Readable()
}

// committedRangeHeld reports whether committed storage holds any key in
// the key range of index name, read under adm.
func committedRangeHeld(db *pebble.DB, adm *pebbleStorage.Admission, name string) (bool, error) {
	if err := adm.Readable(); err != nil {
		return false, err
	}
	start, end := pebbleindex.KeyRange(name)
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return false, err
	}
	held := iter.First()
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return false, err
	}
	if err := iter.Close(); err != nil {
		return false, err
	}
	return held, adm.Readable()
}

// recoverAbandonedBuilds records, for clearAbandonedBuilds, every fresh
// index build whose marker the database still holds: a build no update
// published before the store last closed or crashed, whose committed chunks
// would otherwise stay in the replicated keyspace. It clears them at once
// when the barrier admits a write. The CALLER MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) recoverAbandonedBuilds() error {
	// The scan reads the raw database: it runs under an admission of its
	// own, taken before the iterator opens and held through the scan and
	// the cleanup, so a gate close during Open drains it like any read.
	adm, err := s.seals.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	lo := []byte(indexBuildMarkerPrefix)
	hi := append([]byte(indexBuildMarkerPrefix[:len(indexBuildMarkerPrefix)-1]), indexBuildMarkerPrefix[len(indexBuildMarkerPrefix)-1]+1)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return err
	}
	for iter.First(); iter.Valid(); iter.Next() {
		name := string(iter.Key()[len(lo):])
		s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: name})
		// Its range may hold a partial replacement until the undo runs.
		s.replacing.hold(name)
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return err
	}
	if err := iter.Close(); err != nil {
		return err
	}
	// A cleanup the barrier no longer writes leaves the builds recorded:
	// the next update, hash or snapshot clears them first, or refuses.
	_ = s.clearAbandonedBuilds(adm)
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
// replica holds must not outlive the failure. The attached lessor is
// rebuilt the same way: a grant, revoke, keep-alive, checkpoint or binding
// staged into the discarded batch has already changed its tables in
// memory, and a lease sequence advanced past what storage holds would give
// the update's retry a lease ID no other replica grants. Leases the
// discarded batch did not change keep their deadlines and pending
// checkpoints (resyncLessor). When the lessor cannot be rebuilt, it returns
// an *engine.LessorResyncError carrying both errors, as the MVCC engine's
// resyncLessor does, and records the failure, which refuses every later
// Update until a reopen or a snapshot recovery (resyncErr). When the registry cannot
// be rebuilt either, it returns a *LogsResyncError.
func (s *PebbleStateMachine) resyncLogs(applyErr error, adm *pebbleStorage.Admission) error {
	if err := s.resyncLessor(adm); err != nil {
		s.resyncErr = fmt.Errorf("pebble: restore the lease table after a failed Update: %w", err)
		applyErr = &engine.LessorResyncError{ApplyErr: applyErr, RestoreErr: err}
	}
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
// registry and the lessor before it returns (resyncLogs).
//
// The apply loop stays in this method rather than a helper: it is the seam
// test/buildgates checks for statemachine.ResolveApplyError (go-qrdb#520).
func (s *PebbleStateMachine) Update(_ context.Context, entries []sm.Entry, results []sm.Result) (err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.db == nil {
		return &NotOpenError{}
	}
	if s.recoveryFailed {
		return &recoveryIncompleteError{}
	}
	if s.resyncErr != nil {
		return fmt.Errorf("pebble: update refused until the store is reopened or recovered from a snapshot: %w", s.resyncErr)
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
	s.applyingAdm, s.applyingIndexes = adm, nil
	defer func() {
		if err != nil {
			for i := len(s.applyingUndo) - 1; i >= 0; i-- {
				s.applyingUndo[i]()
			}
		}
		// The records of the indexes this update built in its batch end with
		// it, committed or abandoned (bindIndex).
		s.unbindIndexes(err != nil)
		s.applying, s.applyingAdm, s.applyingIndexes, s.applyingIndexesBatch = nil, nil, nil, nil
		s.applyingIndexesOf = nil
		s.applyingUndo, s.applyingCommitted = nil, nil
		s.applyingDropped, s.applyingDroppedBatch = nil, nil
	}()
	if updateAdmittedHook != nil {
		updateAdmittedHook()
	}
	// A build an earlier update abandoned while its barrier sealed is
	// cleared before this update stages anything.
	if err := s.clearAbandonedBuilds(adm); err != nil {
		return &WriteError{Err: err}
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
	// A renewal this Update applies is undone by resyncLessor if the Update
	// does not commit (lease.Lessor.BeginBatch).
	if s.lessor != nil {
		s.lessor.BeginBatch()
	}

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
	// Every index mutation this update staged, the record writes'
	// maintenance and an index create's or drop's rebuild alike, ran under
	// adm, the one admission the update holds (indexAdmission). A sealed
	// episode that began after those writes passed their own check, even
	// one a resume has ended since, refuses the commit here: the seal's
	// drain no longer covers them. The refusal runs the staged undos.
	if beforeCommitHook != nil {
		beforeCommitHook()
	}
	if err := adm.Writable(); err != nil {
		return &WriteError{Err: err}
	}
	if err := commitPebbleBatch(batch); err != nil {
		return &WriteError{Err: err}
	}
	for _, committed := range s.applyingCommitted {
		committed()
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
//   - index.IndexDefinitionRequest: returns index.IndexDefinition of the named index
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
	// store's lease with another store's reads. The state digest reads the
	// replicated keyspace as a hash does, so it takes the lock with no
	// abandoned build's chunks left in storage (rlockSettled).
	// Any other query takes it so too once an abandoned build is recorded:
	// the undo of an in-place replacement (clearIndexBuild) may not have put
	// the replaced index's entries back yet.
	if _, digest := query.(statedigest.Query); digest {
		if err := s.rlockSettled(); err != nil {
			return nil, err
		}
	} else if s.mu.RLock(); len(s.abandonedBuilds) > 0 {
		s.mu.RUnlock()
		if err := s.rlockSettled(); err != nil {
			return nil, err
		}
	}
	if s.db == nil {
		s.mu.RUnlock()
		return nil, &NotOpenError{}
	}
	if s.recoveryFailed {
		s.mu.RUnlock()
		return nil, &recoveryIncompleteError{}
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
		return admittedIndex(idx, adm, nil).Get(q.Value)

	case index.IndexScanRequest:
		idx, ok := s.indexes[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return admittedIndex(idx, adm, nil).Scan(q.Start, q.End)

	// The definition and the list are answered from memory, so they check the
	// admission themselves, as an index scan does through admittedIndex.
	case index.IndexDefinitionRequest:
		if err := adm.Readable(); err != nil {
			return nil, err
		}
		if _, ok := s.indexes[q.IndexName]; !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return index.IndexDefinition{Owner: s.indexOwners[q.IndexName], ValueType: s.indexValueTypes[q.IndexName]}, nil

	case index.IndexPageRequest:
		idx, ok := s.indexes[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		reason := "this state machine does not serve index pages"
		// A text index at another encoding than TextEncodingVersion is
		// refused by that encoding (SPEC row index-paging). A numeric index
		// has no text encoding.
		if enc := index.TextEncodingOf(idx); s.indexValueTypes[q.IndexName] != index.IndexValueTypeNumeric && enc != index.TextEncodingVersion {
			reason = fmt.Sprintf("its text entries are recorded at encoding version %d, which does not sort by value, and %s", enc, reason)
		}
		return nil, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: reason}

	case index.IndexListRequest:
		if err := adm.Readable(); err != nil {
			return nil, err
		}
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
	// It reads under no abandoned build, as Lookup does.
	if s.mu.RLock(); len(s.abandonedBuilds) > 0 {
		s.mu.RUnlock()
		if err := s.rlockSettled(); err != nil {
			return nil, err
		}
	}
	defer s.mu.RUnlock()

	if s.db == nil {
		return nil, &NotOpenError{}
	}
	if s.recoveryFailed {
		return nil, &recoveryIncompleteError{}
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
	if err := s.rlockSettled(); err != nil {
		return nil, err
	}
	defer s.mu.RUnlock()

	if s.db == nil {
		return nil, &NotOpenError{}
	}
	if s.recoveryFailed {
		return nil, &recoveryIncompleteError{}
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

	// Every index's range is held from before the clear until the indexes
	// are restored: a direct call made on a handle of an index before the
	// recovery would otherwise read the cleared range, or write into it a
	// key the snapshot never held. The hold waits for the calls in flight.
	held, fresh := s.holdRecoveryRanges()

	// Clear all existing data.
	if err := s.clearAll(); err != nil {
		// Nothing was cleared: the names this recovery held are released,
		// and those held before (an abandoned build's, or a failed
		// recovery's) stay held.
		s.releaseNames(fresh)
		return &SnapshotError{Op: "recover", Err: err}
	}
	// The clear took every abandoned build's chunks and marker with it; a
	// range still recorded would delete the recovered index of its name.
	// Its name, held since the build was abandoned, stays held with the
	// others. A recovery that fails from here on has left the ranges
	// cleared under the old handles, so it keeps every name held
	// (recoveryHeld) until a later recovery restores the indexes; one that
	// succeeds releases them all.
	held = append(held, s.dropAbandonedBuilds()...)
	// The store's own reads and Updates are refused with the direct calls
	// (recoveryFailed): they would answer from, or build on, storage that
	// holds neither the old state nor the snapshot's.
	s.recoveryFailed = true
	defer func() {
		if s.recoveryFailed {
			s.recoveryHeld = held
		} else {
			s.releaseRecoveryRanges(held)
		}
	}()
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

	// The lessor and the index set are the ones the snapshot defines, so an
	// earlier Update's failed rollback (resyncLogs) no longer stands.
	s.resyncErr = nil
	s.recoveryFailed = false
	return nil
}

// holdRecoveryRanges holds, for a snapshot recovery, the name of every
// index the store publishes and every name a failed recovery left held,
// waiting for the direct calls in flight in their ranges. It returns them
// all, and those of them no hold held before (fresh). The CALLER MUST HOLD
// s.mu for writing.
func (s *PebbleStateMachine) holdRecoveryRanges() (names, fresh []string) {
	names = slices.Clone(s.recoveryHeld)
	for name := range s.indexes {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	for _, name := range names {
		if s.replacing.hold(name) {
			fresh = append(fresh, name)
		}
	}
	return names, fresh
}

// releaseRecoveryRanges releases names, which holdRecoveryRanges held,
// and forgets the names a failed recovery left held: the caller's names
// include them. The CALLER MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) releaseRecoveryRanges(names []string) {
	s.releaseNames(names)
	s.recoveryHeld = nil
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
	if err := s.rlockSettled(); err != nil {
		return 0, err
	}
	defer s.mu.RUnlock()

	if s.db == nil {
		return 0, &NotOpenError{}
	}
	if s.recoveryFailed {
		return 0, &recoveryIncompleteError{}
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
	return s.putBaseKV(batch, payload, false)
}

// putBaseKV is the body of a base KV put. indexed is true for a put in the
// form protocol.OpIndexedWrite: a value that is not a JSON object then still
// removes the index entries of the value it replaces (updateIndexesOnWrite),
// and a failed read of that value stops the apply.
func (s *PebbleStateMachine) putBaseKV(batch *pebble.Batch, payload []byte, indexed bool) (sm.Result, []pebbleNotification, error) {
	cmd, err := kv.DecodeCommand(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil, nil
	}

	// Capture previous value for index maintenance and watch notifications.
	oldValue, readErr := s.valueInBatch(batch, cmd.Key)
	if indexed && readErr != nil {
		return sm.Result{}, nil, readErr
	}
	prevKv := s.watchPrevKV(batch, cmd.Key)

	// Index maintenance runs BEFORE the data write is staged: a unique
	// violation must refuse the whole write, never land it and then
	// discover the index disagrees.
	if res, handled, ierr := s.precheckAndUpdateIndexes(batch, cmd.Key, oldValue, cmd.Value, indexed); handled {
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
	if res, handled, ierr := s.precheckAndUpdateIndexes(batch, cmd.Key, nil, cmd.Value, false); handled {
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

	if err := s.removeIndexesOnDelete(batch, key, current); err != nil {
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
	return s.swap(batch, payload, false)
}

// swap is the body of a guarded swap; indexed has the meaning it has in
// putBaseKV. The index check runs only once the guard has passed, so a lost
// swap is answered as one.
func (s *PebbleStateMachine) swap(batch *pebble.Batch, payload []byte, indexed bool) (sm.Result, []pebbleNotification, error) {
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

	if res, handled, ierr := s.precheckAndUpdateIndexes(batch, key, current, next, indexed); handled {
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

// pebbleHandleSwapErasingHistory applies an OpSwapErasingHistory entry. This
// state machine keeps no revisions, so once the key is accepted it is the
// plain swap.
func pebbleHandleSwapErasingHistory(s *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
	res, refused, err := statemachine.SwapErasingHistoryRefusal(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if refused {
		return res, nil, nil
	}
	return pebbleHandleCompareAndSwap(s, batch, payload)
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

	if err := s.removeIndexesOnDelete(batch, key, oldValue); err != nil {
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
	return s.putMVCC(batch, payload, false)
}

// putMVCC is the body of an MVCC put. indexed is true for a put in the form
// protocol.OpIndexedWrite: the key's index entries then move in batch with the
// record, and a unique conflict refuses the put before anything is staged. A
// put without the form clears the strict marks over key instead.
func (s *PebbleStateMachine) putMVCC(batch *pebble.Batch, payload []byte, indexed bool) (sm.Result, []pebbleNotification, error) {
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

	if indexed {
		oldValue, rerr := s.valueInBatch(batch, key)
		if rerr != nil {
			return sm.Result{}, nil, rerr
		}
		if res, handled, ierr := s.precheckAndUpdateIndexes(batch, key, oldValue, value, true); handled {
			return res, nil, ierr
		}
	} else if err := s.dropStrictMarks(batch, key); err != nil {
		return sm.Result{}, nil, err
	}

	if err := batch.Set(key, value, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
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
	return s.putMVCCIfAbsent(batch, payload, false)
}

// putMVCCIfAbsent is the body of an MVCC conditional put; indexed has the
// meaning it has in putMVCC. A present key is answered before the unique
// check.
func (s *PebbleStateMachine) putMVCCIfAbsent(batch *pebble.Batch, payload []byte, indexed bool) (sm.Result, []pebbleNotification, error) {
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

	if indexed {
		if res, handled, ierr := s.precheckAndUpdateIndexes(batch, key, nil, value, true); handled {
			return res, nil, ierr
		}
	} else if err := s.dropStrictMarks(batch, key); err != nil {
		return sm.Result{}, nil, err
	}

	if err := batch.Set(key, value, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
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
	return s.deleteMVCC(batch, payload, false)
}

// deleteMVCC is the body of an MVCC delete. indexed is true for a delete in
// the form protocol.OpIndexedWrite: the key's index entries then leave in
// batch with the record. A delete without the form clears the strict marks
// over key instead.
func (s *PebbleStateMachine) deleteMVCC(batch *pebble.Batch, payload []byte, indexed bool) (sm.Result, []pebbleNotification, error) {
	key, err := protocol.DecodeMVCCDelete(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(key); refused {
		return res, nil, nil
	}

	// Capture previous value for watch notifications.
	prevKv := s.watchPrevKV(batch, key)

	if indexed {
		oldValue, rerr := s.valueInBatch(batch, key)
		if rerr != nil {
			return sm.Result{}, nil, rerr
		}
		if err := s.removeIndexesOnDelete(batch, key, oldValue); err != nil {
			return sm.Result{}, nil, err
		}
	} else if err := s.dropStrictMarks(batch, key); err != nil {
		return sm.Result{}, nil, err
	}

	if err := batch.Delete(key, pebble.Sync); err != nil {
		return sm.Result{}, nil, &WriteError{Err: err}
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
		if verr := engine.CheckUniqueViolation(nil, s.updateIndexes(batch), s.indexFields, s.indexScopes, op.Key, op.Value); verr != nil {
			return nil, verr
		}
		if err := s.updateIndexesOnWrite(batch, op.Key, oldValue, op.Value, false); err != nil {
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

		if err := s.removeIndexesOnDelete(batch, op.Key, oldValue); err != nil {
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
	// it from committed storage (resyncLessor).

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
		seq, appendErr := s.auditChain.Append(pebbleAuditWriter{batch: batch}, tenantID, ev)
		if appendErr != nil {
			// A table-write fault is local to this replica and must halt
			// apply, never be answered as a refusal its peers did not make --
			// exactly the lease-table TableWriteError rule. Everything else
			// Append can return (a missing Timestamp, an event that will not
			// re-marshal) is a deterministic consequence of the bytes in the
			// committed entry: every replica reaches the identical refusal
			// from the identical input, so it is encoded as an application
			// result, the same way an invalid lease TTL is, rather than
			// returned as a Go error that would stall Raft on a command every
			// replica is equally unable to apply.
			var twe *vlog.TableWriteError
			if errors.As(appendErr, &twe) {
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
}

// Set stages key = value.
func (w pebbleAuditWriter) Set(key, value []byte) error {
	return w.batch.Set(key, value, pebble.Sync)
}

// Delete stages the removal of key.
func (w pebbleAuditWriter) Delete(key []byte) error {
	return w.batch.Delete(key, pebble.Sync)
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
	if indexCreateHook != nil {
		indexCreateHook(name, batch)
	}
	// record is the catalog record of the definition this create applies:
	// the payload, unless the definition applied differs from the command
	// (an encoding-only rebuild keeps the existing definition, a rebuild
	// never moves an index off the ordered encoding).
	record := payload
	redefined := false
	// The rescope check, the clear and the backfill below read the store, so
	// the create runs under one admission throughout: the update's own, so a
	// quiesce gate that closes while the update drains does not abort a
	// create the drain is waiting for. An actual seal refuses the create
	// before it reads or changes anything.
	adm, release, err := s.indexAdmission()
	if err != nil {
		return sm.Result{}, nil, err
	}
	defer release()
	if err := adm.Readable(); err != nil {
		return sm.Result{}, nil, err
	}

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
			// The check reads the apply batch for a key-order create of the
			// revised form, or for a text create of a name an earlier entry
			// of the same Update bound to the batch for its reads
			// (reboundView), so a duplicate an earlier entry of the same
			// Update staged refuses the rescope as it does on a member that
			// applied that entry in its own Update. Any other create's check,
			// a key-order create without KeyOrderRecord included, reads
			// committed storage, as on the merge base (docs/SPEC.md: a
			// command form applies the rules it applied before), whatever
			// its backfill reads.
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
		// A numeric create carrying KeyOrderRecord is proposed without
		// Rescope, and the revised check below covers text alone, so one
		// that changes both the value type and the scope of the index is
		// checked here: a unique rebuild over two records of the new scope
		// holding one value is refused as a unique rescope is, before
		// anything is cleared. The check reads what the backfill reads. A
		// create without KeyOrderRecord applies the rules it always applied:
		// its backfill leaves the second record out.
		if !opts.Rescope && opts.KeyOrderRecord && opts.Unique && valueType == index.IndexValueTypeNumeric &&
			s.indexValueTypes[name] != valueType && !bytes.Equal(s.indexScopes[name], scope) {
			conflict, err := s.rescopeHasDuplicates(s.createSource(batch, opts), fieldName, scope, engine.UniqueCheckConfig(pebbleIndexConfig(name, opts), valueType, opts), false)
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

	// Sparse is carried on the config for fidelity with the command; no Index
	// implementation reads it, so nothing observable changes here.
	//
	// CaseSensitive is derived from the command instead of left at its zero
	// value. This handler used to discard the flag, so an
	// index:"case_insensitive" definition became a case-SENSITIVE index and a
	// lookup for "Alpha" over a stored "alpha" answered empty with a nil error
	// (go-qrdb#34).
	cfg := pebbleIndexConfig(name, opts)
	c := indexCreate{
		name: name, fieldName: fieldName, owner: opts.Owner, scope: scope,
		valueType: valueType, cfg: cfg, existing: existing, exists: exists,
		keyOrderRecord: revised, uniqueStrict: ordered && opts.Unique && opts.UniqueStrict,
	}

	idx, idxErr := pebbleindex.NewWithConfig(s.db, name, cfg, pebbleindex.WithGate(indexGate{w: s.seals, s: s, name: name}))
	if idxErr != nil {
		return sm.Result{}, nil, idxErr
	}

	// A key-order create (opts.KeyOrder, proposed only once every member
	// applies it, featuregate.IndexKeyOrder) backfills from the indexed
	// apply batch, so its entries include the records earlier entries of the
	// same Update staged: a member that applies those entries in separate
	// Updates reaches the same index. So does a text create of a name an
	// earlier entry of the same Update bound to the batch (reboundView), as
	// the index it rebuilds staged its entries there. Any other create reads
	// committed storage, as a member that predates the flag does.
	src := s.createSource(batch, opts)
	if reboundView {
		src = batch
	}

	// A value-ordered text create of the revised form (opts.KeyOrder with
	// opts.KeyOrderRecord, proposed only once every member applies it,
	// featuregate.IndexKeyOrderRecord) stages its clear and its backfill in
	// the apply batch with its catalog record, so a crash or a failed commit
	// leaves none of them (go-qrdb#2633). Its backfill returns a scan or
	// storage failure, so the Update fails and abandons the batch rather than
	// committing an incomplete index with its record (backfillEntries,
	// strict).
	// A create in an Update that also runs a revised rebuild
	// (bindRevisedRebuilds) of its own name, or of one whose key range
	// overlaps its own, stages its clear and entries in the batch too, so
	// the two keep their order there and the rebuild's failed commit leaves
	// none of them (go-qrdb#2677); it reads what it reads unbound. A create
	// apart from every revised rebuild builds as in any other Update, in
	// bounded chunks a failed commit abandons (abandonBuild).
	early := !ordered && !rebound && batch != nil && s.revisedRebuildOverlaps(name)

	// So does a create that replaces an index, or whose key range overlaps
	// a drop or a staged clear earlier in the same update (the drop of "a"
	// covers the entries of "a:b"; stagedClearOverlaps), or that follows a
	// create bound to the batch earlier in the same update:
	// it stages its clear and its entries in the update batch, after the
	// writes the update made before it. The entries it replaces stay in
	// storage, published, until the update commits, so a seal during the
	// backfill or a failed commit leaves the replaced index whole, and the
	// earlier drop's deletions, staged in the same batch, come before the
	// rebuilt entries and never erase them.
	// So does a create of a name whose key range committed storage already
	// holds entries under (an index created without a catalog record,
	// absent from s.indexes after a reopen): those entries are replicated
	// state, and a fresh build would delete them before its update
	// publishes, so a failed commit would leave the replica without them.
	held := false
	if batch != nil && !ordered && !rebound && !early && !exists {
		var err error
		if held, err = committedRangeHeld(s.db, adm, name); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
	}
	overlaps := batch != nil && s.stagedClearOverlaps(batch, name)
	// A replacement neither of the revised forms reads (ordered, rebound
	// or early) builds in place instead, when nothing of its update stands
	// in the way (replacesInPlace): the entries it replaces move to a
	// node-local backup and its own commit to the emptied key range, both
	// in bounded chunks, and the update publishing it drops the backup, so
	// the memory it holds stays bounded however many records it indexes.
	// The replaced entries stay in storage until that update commits: a
	// seal during the build or a failed commit puts them back
	// (clearIndexBuild), and every read waits for that (rlockSettled).
	replace := false
	if batch != nil && !ordered && !rebound && !early && !overlaps && (exists || held) {
		var err error
		if replace, err = replacesInPlace(s.db, batch, adm, name); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
	}
	if batch != nil && !replace && (ordered || rebound || early || exists || held || overlaps) {
		bound, ok := indexbatch.Bind(idx, batch)
		if !ok {
			_ = idx.Close()
			return sm.Result{}, nil, &indexBindError{Name: name}
		}
		// Only a create the merge base bound (ordered, rebound or early)
		// binds the name for a later create's reads; a replacement, or a
		// create after a drop, stages its writes in the batch but binds the
		// name for writes alone (boundIndex.early), so a later text create of
		// the name reads what it read on the merge base, whichever entries
		// Raft grouped into this Update.
		s.bindIndex(name, early || (!ordered && !rebound))
		view := admittedIndex(bound, adm, batch)
		if err := view.Clear(); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
		s.noteDropped(batch, name)
		if err := s.backfillEntries(src, view.Put, fieldName, scope, adm, ordered, ordered && opts.UniqueStrict); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
		s.publishIndex(c, idx, nil)
		if err := recordIndexCatalog(batch, c, opts, record, redefined || strictDropped); err != nil {
			return sm.Result{}, nil, err
		}
		return sm.Result{Value: 1}, nil, nil
	}

	// A create of a name no index holds, or a replacement building in place
	// (replace, after moving the entries it replaces to their backup),
	// writes the clear of the entries
	// already stored under the name (left by a create applied again over
	// storage that outlived the in-memory index, possibly in an older term
	// encoding) and the backfill's entries to the database incrementally,
	// under the create's admission, rather than staging the whole index in
	// the update batch, so the memory a create holds stays bounded however
	// many records it indexes. The clear is one range deletion, the range
	// Clear empties, written once the create's admission still writes; the
	// backfill commits its entries in chunks of backfillChunkKeys.
	if err := adm.Writable(); err != nil {
		_ = idx.Close()
		return sm.Result{}, nil, err
	}
	start, end := pebbleindex.KeyRange(name)
	// The clear and the build's marker commit together: from here until the
	// update that publishes the index deletes the marker, a reopen finds the
	// build unpublished and clears it, or puts back the entries a replacement
	// replaced (recoverAbandonedBuilds).
	if replace {
		// Direct calls to the replaced index stay out of its range from
		// here until the replacement publishes or is put back.
		s.replacing.hold(name)
		if begun, err := beginIndexReplace(s.db, adm, name); err != nil {
			_ = idx.Close()
			if begun {
				s.abandonBuild(name, adm)
			} else {
				s.replacing.release(name)
			}
			return sm.Result{}, nil, err
		}
		// A later create of the update whose key range overlaps this one
		// stages its build in the batch, as after a drop.
		s.noteDropped(batch, name)
	} else if err := beginIndexBuild(s.db, name, start, end); err != nil {
		_ = idx.Close()
		return sm.Result{}, nil, err
	}
	// The composed scope bounds maintenance on every subsequent write and
	// this create's own backfill.
	chunks := &backfillChunks{db: s.db, idx: idx, adm: adm, update: batch}
	defer chunks.close()
	// The chunks the backfill commits are visible in storage before the
	// update publishes the index: a create that does not publish, or whose
	// update does not commit, abandons them (abandonBuild).
	if err := s.backfillEntries(src, chunks.put, fieldName, scope, adm, false, false); err != nil {
		_ = idx.Close()
		s.abandonBuild(name, adm)
		return sm.Result{}, nil, err
	}
	if err := chunks.flush(); err != nil {
		_ = idx.Close()
		s.abandonBuild(name, adm)
		return sm.Result{}, nil, err
	}
	s.publishIndex(c, idx, func() { s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: name}) })
	if err := batch.Delete(indexBuildMarkerKey(name), nil); err != nil {
		return sm.Result{}, nil, err
	}
	if replace {
		bs, be := indexBackupRange(name)
		if err := batch.DeleteRange(bs, be, nil); err != nil {
			return sm.Result{}, nil, err
		}
		// Once the update commits, the range holds the published
		// replacement; an update that does not commit abandons the build
		// (publishIndex), whose undo releases the lock.
		s.stageIndexChange(func() {}, func() { s.replacing.release(name) })
	}
	if err := recordIndexCatalog(batch, c, opts, record, redefined || strictDropped); err != nil {
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: 1}, nil, nil
}

// indexCreate is what an index create publishes: the definition the create
// command names, and the index it replaces, if any.
type indexCreate struct {
	name, fieldName, owner string
	scope                  []byte
	valueType              index.IndexValueType
	cfg                    index.IndexConfig
	existing               index.Index
	exists                 bool
	// keyOrderRecord marks a create of the revised form
	// (protocol.IndexCreateOptions.KeyOrderRecord), which marks the index it
	// builds (indexKeyOrderRecord).
	keyOrderRecord bool
	// uniqueStrict marks a unique create of the revised form carrying
	// protocol.IndexCreateOptions.UniqueStrict, which marks the index it
	// builds (indexUniqueStrict).
	uniqueStrict bool
}

// publishIndex publishes idx as c's definition for the rest of the update,
// whose later writes maintain it in the same batch. The index c replaces is
// closed only once the update has committed; if the update fails instead,
// the undo puts c's previous definition back, closes idx and runs dropped
// (when not nil), which removes what the create built outside the update
// batch.
func (s *PebbleStateMachine) publishIndex(c indexCreate, idx *pebbleindex.Index, dropped func()) {
	restore := s.indexDefinitionRestore(c.name)
	s.indexes[c.name] = idx
	s.indexOwners[c.name] = c.owner
	s.indexFields[c.name] = c.fieldName
	s.indexScopes[c.name] = c.scope
	s.indexValueTypes[c.name] = c.valueType
	s.indexConfigs[c.name] = c.cfg
	if c.keyOrderRecord {
		s.indexKeyOrderRecord[c.name] = true
	} else {
		delete(s.indexKeyOrderRecord, c.name)
	}
	if c.uniqueStrict {
		s.indexUniqueStrict[c.name] = true
	} else {
		delete(s.indexUniqueStrict, c.name)
	}
	s.applyingIndexes = nil
	var retire func()
	if c.exists {
		existing := c.existing
		retire = func() { _ = existing.Close() }
	}
	s.stageIndexChange(func() {
		restore()
		_ = idx.Close()
		if dropped != nil {
			dropped()
		}
	}, retire)
}

// backfillChunks stages a create's entries in idx, chunk by
// chunk: each chunk is an indexed Pebble batch of its own, which put commits
// once it holds backfillChunkKeys entries, re-checking the create's
// admission first, and flush commits the last one.
type backfillChunks struct {
	db     *pebble.DB
	idx    *pebbleindex.Index
	adm    *pebbleStorage.Admission
	update *pebble.Batch
	chunk  *pebble.Batch
	view   index.Index
}

// backfillChunkError is a chunk commit's failure, which ends the backfill
// rather than skipping an entry.
type backfillChunkError struct {
	Err error
}

// abandonedBuildClearError is the failure of clearing an abandoned index
// build's key range and marker (clearAbandonedBuilds).
type abandonedBuildClearError struct {
	Name string
	Err  error
}

func (e *abandonedBuildClearError) Error() string {
	return "pebble: clear abandoned build of index " + strconv.Quote(e.Name) + ": " + e.Err.Error()
}

// abandonedBuild is a fresh build of index name that committed chunks and
// did not publish (abandonBuild).
type abandonedBuild struct {
	name string
}

func (e *abandonedBuildClearError) Unwrap() error { return e.Err }

func (e *backfillChunkError) Error() string {
	return "pebble: index backfill chunk: " + e.Err.Error()
}

func (e *backfillChunkError) Unwrap() error { return e.Err }

// put stages the entry for key in the current chunk, through the index's
// view of the chunk under the create's admission (whose unique check reads
// the earlier chunks, committed, and this one), and commits the chunk once
// it is full.
func (b *backfillChunks) put(key, value []byte) error {
	if b.chunk == nil {
		b.chunk = b.db.NewIndexedBatch()
		b.view = admittedIndex(b.idx, b.adm, b.chunk)
	}
	if err := b.view.Put(key, value); err != nil {
		return err
	}
	if int(b.chunk.Count()) >= backfillChunkKeys {
		if err := b.flush(); err != nil {
			return &backfillChunkError{Err: err}
		}
	}
	return nil
}

// flush commits the current chunk, if it holds anything, once the create's
// admission still reads and writes.
func (b *backfillChunks) flush() error {
	chunk := b.chunk
	b.chunk, b.view = nil, nil
	if chunk == nil {
		return nil
	}
	defer func() { _ = chunk.Close() }()
	if chunk.Empty() {
		return nil
	}
	if err := b.adm.Readable(); err != nil {
		return err
	}
	if backfillChunkHook != nil {
		backfillChunkHook(chunk, b.update)
	}
	if err := b.adm.Writable(); err != nil {
		return err
	}
	return chunk.Commit(pebble.NoSync)
}

// close releases a chunk the backfill left uncommitted.
func (b *backfillChunks) close() {
	if b.chunk != nil {
		_ = b.chunk.Close()
		b.chunk, b.view = nil, nil
	}
}

// forgetIndex removes name's definition from every index map.
func (s *PebbleStateMachine) forgetIndex(name string) {
	delete(s.indexes, name)
	delete(s.indexOwners, name)
	delete(s.indexFields, name)
	delete(s.indexScopes, name)
	delete(s.indexValueTypes, name)
	delete(s.indexConfigs, name)
	delete(s.indexKeyOrderRecord, name)
	delete(s.indexUniqueStrict, name)
	s.applyingIndexes = nil
}

// indexDefinitionRestore returns a func that puts name's entry in every
// index map back as it is now: present with its current values, or absent.
func (s *PebbleStateMachine) indexDefinitionRestore(name string) func() {
	restores := []func(){
		restoreMapEntry(s.indexes, name),
		restoreMapEntry(s.indexOwners, name),
		restoreMapEntry(s.indexFields, name),
		restoreMapEntry(s.indexScopes, name),
		restoreMapEntry(s.indexValueTypes, name),
		restoreMapEntry(s.indexConfigs, name),
		restoreMapEntry(s.indexKeyOrderRecord, name),
		restoreMapEntry(s.indexUniqueStrict, name),
	}
	return func() {
		for _, r := range restores {
			r()
		}
		s.applyingIndexes = nil
	}
}

// restoreMapEntry returns a func that puts m[name] back as it is now.
func restoreMapEntry[V any](m map[string]V, name string) func() {
	v, ok := m[name]
	return func() {
		if ok {
			m[name] = v
		} else {
			delete(m, name)
		}
	}
}

// stageIndexChange records a change the update in progress made to the
// index maps: undo reverts it if the update fails, and committed (when not
// nil) runs once the update's batch has committed. Outside an update the
// change is final and committed runs now.
func (s *PebbleStateMachine) stageIndexChange(undo, committed func()) {
	if s.applying == nil {
		if committed != nil {
			committed()
		}
		return
	}
	s.applyingUndo = append(s.applyingUndo, undo)
	if committed != nil {
		s.applyingCommitted = append(s.applyingCommitted, committed)
	}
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

	adm, release, err := s.indexAdmission()
	if err != nil {
		return sm.Result{}, nil, err
	}
	defer release()
	// The clear is staged in the update's batch, as the entries the update
	// itself wrote are, and the index is closed only once the update has
	// committed: a refused update leaves the index published with every
	// entry.
	if err := admittedIndex(idx, adm, batch).Clear(); err != nil {
		return sm.Result{}, nil, err
	}
	// A value-ordered create recorded the definition in the index catalog;
	// the drop removes it in the apply batch, so a reopened store or a
	// snapshot recovery never restores the dropped index.
	if err := deleteCatalogRecord(batch, name); err != nil {
		return sm.Result{}, nil, err
	}
	restore := s.indexDefinitionRestore(name)
	s.forgetIndex(name)
	s.noteDropped(batch, name)
	s.stageIndexChange(restore, func() { _ = idx.Close() })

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
// definition carrying the key-order flag, applied with an apply batch. Its
// uniqueness check, clear and backfill read and write the batch and its
// definition is recorded in it.
func pebbleOrderedCreate(batch *pebble.Batch, opts protocol.IndexCreateOptions) bool {
	return batch != nil && opts.KeyOrder && engine.IndexCreateValueType(opts) != index.IndexValueTypeNumeric
}

// boundIndex records, for the running Update, that the index of its name
// is built in the apply batch. Every index write of an Update is staged in
// its batch (updateIndexes), so the record changes only what a later create
// of the name reads (pebbleHandleIndexCreate).
type boundIndex struct {
	// early marks a binding made only so the index writes are staged in
	// the apply batch: ahead of a revised rebuild later in the Update
	// (bindRevisedRebuilds), or by a replacement or a create after a drop
	// the merge base did not bind; a create over it reads what it reads
	// over an index no earlier entry bound.
	early bool
}

// bindIndex records that the index named name is built, for the rest of
// the running Update, in the apply batch: its writes, and those of every
// later entry of the Update, are staged there, and its reads -- a later
// put's uniqueness check among them -- see the entries staged there.
func (s *PebbleStateMachine) bindIndex(name string, early bool) {
	if s.batchBound == nil {
		s.batchBound = make(map[string]boundIndex)
	}
	s.batchBound[name] = boundIndex{early: early}
}

// bindRevisedRebuilds records as bound, before the first entry of the
// Update applies, every index the store holds when an entry of entries may
// rebuild one by the value-ordered path of the revised form: a text create,
// top-level or wrapped in a guard, that carries
// protocol.IndexCreateOptions.KeyOrderRecord or applies over an index the
// revised form built, which pebbleHandleIndexCreate rebuilds by that path
// even when the create names no key-order flag. The index writes of the
// entries ahead of that create -- a put's maintenance of every index over
// its key among them -- are staged in the batch the rebuild commits
// atomically with its clear, its backfill and its catalog record, as every
// index write of an Update is (updateIndexes), so a failed commit leaves
// none of them (go-qrdb#2677). A name no index holds yet is bound by the
// earlier create that makes it (pebbleHandleIndexCreate).
//
// Binding changes only where the writes are staged: an index reads the
// batch over committed storage, which holds every write an unbound one
// made, so each entry reaches the result it reaches over an unbound index.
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
	// Every index is recorded, not only those rebuilt: a write ahead of the
	// rebuild maintains every index over its key, and each of those writes is
	// staged in the batch the rebuild commits.
	for name := range s.indexes {
		if _, bound := s.batchBound[name]; bound {
			continue
		}
		s.bindIndex(name, true)
	}
}

// revisedRebuildOverlaps reports whether the running Update creates, by the
// revised form (revisedRebuilds), an index whose key range intersects that of
// index name: name itself, or one whose name prefixes the other's, as "a"
// and "a:b".
func (s *PebbleStateMachine) revisedRebuildOverlaps(name string) bool {
	for rebuilt := range s.revisedRebuilds {
		if replaceRangesOverlap(rebuilt, name) {
			return true
		}
	}
	return false
}

// pebbleIndexCreatePayload returns the index-create payload cmd applies,
// top-level or as the inner command of an OpGuarded entry, and false when
// cmd applies no index create. These are the only forms dispatch applies a
// create in: OpBatch and OpTransaction carry put and delete operations alone
// (pebbleOpSupported), and protocol.DecodeGuarded refuses a nested guard.
// A guard whose compares fail leaves the create unapplied; binding it
// anyway changes only where the Update's index writes are staged.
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

// unbindIndexes ends the bindings of the Update that is ending, so no
// create of a later Update reads a batch that has been committed or
// abandoned. No index served is bound to the batch: the Update's index
// writes are staged through views of it (updateIndexes), and a failed
// Update's undo (stageIndexChange) puts the index maps back, so whether
// the Update failed, the argument, changes nothing here.
func (s *PebbleStateMachine) unbindIndexes(_ bool) {
	s.revisedRebuilds = nil
	clear(s.batchBound)
}

// noteDropped records that the update in progress staged in batch the
// deletion of the entries of the index named name (a drop, or the clear of
// a create staged in the batch), so a create later in the same update
// whose key range overlaps it stages its build in that batch after the
// deletion (stagedClearOverlaps). Outside an update it records nothing.
func (s *PebbleStateMachine) noteDropped(batch *pebble.Batch, name string) {
	if s.applying == nil || batch == nil {
		return
	}
	if s.applyingDroppedBatch != batch {
		s.applyingDropped, s.applyingDroppedBatch = make(map[string]struct{}), batch
	}
	s.applyingDropped[name] = struct{}{}
}

// stagedClearOverlaps reports whether the update in progress staged in
// batch a deletion (noteDropped) whose key range overlaps the key range of
// the index named name: the deletion of index "a" covers the entries of
// index "a:b" too. A build of name committed to the database ahead of the
// batch would be erased by that deletion when the batch commits, which a
// member applying the two entries in separate updates does not do.
func (s *PebbleStateMachine) stagedClearOverlaps(batch *pebble.Batch, name string) bool {
	if s.applyingDroppedBatch != batch {
		return false
	}
	start, end := pebbleindex.KeyRange(name)
	for d := range s.applyingDropped {
		ds, de := pebbleindex.KeyRange(d)
		if bytes.Compare(ds, end) < 0 && bytes.Compare(start, de) < 0 {
			return true
		}
	}
	return false
}

// recordIndexCatalog writes, in batch, the index-catalog record of the
// definition create c applied, which restoreIndexes reads back: a
// key-order create (opts.KeyOrder, proposed only once every member applies
// it, featuregate.IndexKeyOrder) -- of the revised form, a text one alone
// (pebbleOrderedCreate) -- records its definition, text encoding included,
// so a reopened store or a snapshot recovery restores the index at the
// encoding its entries were written in. record is the command's payload,
// rebuilt from opts when the create redefined the index (an encoding-only
// rebuild keeps the existing definition). Any other create writes no
// record, as a member that predates the flag does; over an existing index
// it removes the record an earlier create under the name left, so no stale
// definition is restored.
func recordIndexCatalog(batch *pebble.Batch, c indexCreate, opts protocol.IndexCreateOptions, record []byte, redefined bool) error {
	if opts.KeyOrder && batch != nil && (!c.keyOrderRecord || c.valueType != index.IndexValueTypeNumeric) {
		if redefined {
			rebuilt, err := indexdef.Record(c.name, c.fieldName, opts)
			if err != nil {
				return err
			}
			record = rebuilt
		}
		return batch.Set(index.CatalogKey(c.name), record, nil)
	}
	if c.exists {
		return deleteCatalogRecord(batch, c.name)
	}
	return nil
}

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
		idx, err := pebbleindex.NewWithConfig(s.db, d.name, cfg, pebbleindex.WithGate(indexGate{w: s.seals, s: s, name: d.name}))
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
	s.applyingIndexes = nil
	return nil
}

// rebindIndexes replaces each index this instance kept from before a Close by
// one of the same definition over the database Open opened, and closes the
// one it replaces: that one still reads the closed database, and a direct
// call on a handle of it would reach that database once its name is released.
// Open runs it before restoreIndexes, which replaces the indexes the catalog
// records and keeps the others as bound here. An index with no recorded
// configuration cannot be bound again; it is closed and forgotten until it is
// created again. So is every index when the log replays from its start
// (replay): one kept would constrain the entries from before its create,
// refusing a put that was accepted when it was first applied. The CALLER
// MUST HOLD s.mu for writing.
func (s *PebbleStateMachine) rebindIndexes(replay bool) error {
	for name, old := range s.indexes {
		if _, ok := old.(*pebbleindex.Index); !ok {
			continue
		}
		cfg, defined := s.indexConfigs[name]
		if replay || !defined {
			_ = old.Close()
			s.forgetIndex(name)
			continue
		}
		idx, err := pebbleindex.NewWithConfig(s.db, name, cfg, pebbleindex.WithGate(indexGate{w: s.seals, s: s, name: name}))
		if err != nil {
			return err
		}
		_ = old.Close()
		s.indexes[name] = idx
	}
	s.applyingIndexes = nil
	return nil
}

// backfillIndex populates idx from every currently-stored key within scope
// whose value carries fieldName, under no admission of its own, logging
// every failure (backfillEntries, not strict): the backfill a create applies
// over committed storage on the merge base.
func (s *PebbleStateMachine) backfillIndex(src pebble.Reader, idx index.Index, fieldName string, scope []byte) {
	_ = s.backfillEntries(src, idx.Put, fieldName, scope, nil, false, false)
}

// backfillPutHook, when set by a test, runs before each entry a strict
// backfill puts (backfillEntries); an error it returns is that put's
// error. Nil in production.
var backfillPutHook func(key []byte) error

// backfillPut puts one backfilled entry through put, through backfillPutHook
// first when a test set it and the backfill is strict.
func backfillPut(put func(key, value []byte) error, strict bool, key, value []byte) error {
	if strict && backfillPutHook != nil {
		if err := backfillPutHook(key); err != nil {
			return err
		}
	}
	return put(key, value)
}

// backfillEntries populates an index, through put, from every
// currently-stored key within scope whose value carries fieldName, for an
// index just created over EXISTING
// data. A single entry's insert failure (a value the index cannot hold, a
// duplicate under a unique index) and a scan failure must not fail the
// create apply (that would stall consensus), so both are logged and the
// index is left as complete as the backfill could make it -- mirroring
// pkg/engine's BackfillIndex contract for the "mvcc"/engine-backed state
// machines. A seal is different: it refuses the backfill outright, with
// the seal's error, so the create publishes no index missing the entries
// the seal cut off. The backfill re-checks adm, the create's admission,
// every backfillSealStride keys and once before it returns. It reads the
// records from src: the create's update batch for a value-ordered create,
// so a record an earlier entry of the same update wrote is indexed too,
// committed storage otherwise.
//
// A strict backfill, a value-ordered text create of the revised form
// staged in the apply batch (pebbleHandleIndexCreate), returns a scan,
// value-read or storage failure of an entry's put instead, so the create's
// Update fails and abandons the batch rather than an incomplete index
// committing with its catalog record and lastApplied; a restart replays the
// entry. A unique violation -- two keys holding one value of a unique index --
// is returned too when uniqueStrict is set (protocol.IndexCreateOptions.
// UniqueStrict): that create refused duplicates before staging, so one here
// means the index would commit without an entry. Without it the later key is
// left out, as a backfill that is not strict leaves it and as the release
// before the flag does, so every member applies the command alike.
func (s *PebbleStateMachine) backfillEntries(src pebble.Reader, put func(key, value []byte) error, fieldName string, scope []byte, adm *pebbleStorage.Admission, strict, uniqueStrict bool) error {
	start, end := pebbleStrictBackfillRange(scope, uniqueStrict)
	iter, err := src.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		if sealErr := adm.Readable(); sealErr != nil {
			return sealErr
		}
		if strict {
			return &ReadError{Key: string(start), Err: err}
		}
		slog.Warn("pebble: index backfill scan failed; index created without backfill",
			"field", fieldName, "error", err)
		return nil
	}
	defer func() { _ = iter.Close() }()

	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if n++; n%backfillSealStride == 0 {
			if err := adm.Readable(); err != nil {
				return err
			}
		}
		key := iter.Key()
		if statemachine.IsReservedKey(key) || !engine.KeyInScope(scope, key) {
			continue
		}
		val, verr := iter.ValueAndErr()
		if verr != nil && strict {
			if sealErr := adm.Readable(); sealErr != nil {
				return sealErr
			}
			return &ReadError{Key: string(key), Err: verr}
		}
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
		if backfillEntryHook != nil {
			backfillEntryHook()
		}
		if err := backfillPut(put, strict, keyCopy, engine.UnquoteJSON(raw)); err != nil {
			var sealed *pebbleStorage.SealedError
			var chunkErr *backfillChunkError
			var dup *index.UniqueViolationError
			if errors.As(err, &sealed) || errors.As(err, &chunkErr) || (strict && (uniqueStrict || !errors.As(err, &dup))) {
				return err
			}
			slog.Warn("pebble: index backfill entry failed; index built without this entry",
				"field", fieldName, "key", string(keyCopy), "error", err)
		}
	}
	if err := iter.Error(); err != nil {
		if sealErr := adm.Readable(); sealErr != nil {
			return sealErr
		}
		if strict {
			return &ReadError{Key: string(start), Err: err}
		}
		slog.Warn("pebble: index backfill scan failed partway; index built without the remainder",
			"field", fieldName, "error", err)
	}
	return adm.Readable()
}

// createSource returns the reader an index create's rescope check and
// backfill read: the indexed apply batch for a value-ordered create
// (opts.KeyOrder), so both see the records earlier entries of the same
// Update staged, and committed storage otherwise.
func (s *PebbleStateMachine) createSource(batch *pebble.Batch, opts protocol.IndexCreateOptions) pebble.Reader {
	if opts.KeyOrder && batch != nil {
		return batch
	}
	return s.db
}

// rescopeHasDuplicates reports whether two keys of scope hold the same
// normalized value of fieldName, over the keys backfillIndex reads, or, for a
// create carrying UniqueStrict (uniqueStrict), the keys backfillEntries
// reads (pebbleStrictBackfillRange).
func (s *PebbleStateMachine) rescopeHasDuplicates(src pebble.Reader, fieldName string, scope []byte, cfg index.IndexConfig, uniqueStrict bool) (bool, error) {
	if rescopeScanHook != nil {
		rescopeScanHook()
	}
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
// The index entries are staged in batch, the handler's indexed batch that
// carries the record write and the update's lastApplied, as pkg/engine's
// UpdateIndexesBatch shares one storage.Batch with both: an overwrite's
// Delete of the old entry and Put of the new one commit with the record or
// not at all, so a seal refusing the Put after the Delete was staged (which
// fails the update) leaves the old entry, and the record it names, in
// place.
//
// A newValue that is not a JSON object adds no entry. indexed says what
// becomes of oldValue's: a write in the form protocol.OpIndexedWrite (true)
// removes them, releasing a unique value the record held; any other write
// (false) keeps them, as the logs that hold one were applied.
func (s *PebbleStateMachine) updateIndexesOnWrite(batch *pebble.Batch, key, oldValue, newValue []byte, indexed bool) error {
	if len(s.indexes) == 0 || statemachine.IsReservedKey(key) {
		return nil
	}

	var newFields map[string]json.RawMessage
	if json.Unmarshal(newValue, &newFields) != nil {
		if !indexed {
			return nil // not a flat JSON object; nothing to index
		}
		newFields = nil
	}
	var oldFields map[string]json.RawMessage
	if len(oldValue) > 0 {
		_ = json.Unmarshal(oldValue, &oldFields) // best-effort
	}

	for name, idx := range s.updateIndexes(batch) {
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
				if indexDeleteStagedHook != nil {
					indexDeleteStagedHook()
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
// its own write. indexed is updateIndexesOnWrite's.
func (s *PebbleStateMachine) precheckAndUpdateIndexes(batch *pebble.Batch, key, oldValue, newValue []byte, indexed bool) (res sm.Result, handled bool, err error) {
	if verr := engine.CheckUniqueViolation(nil, s.updateIndexes(batch), s.indexFields, s.indexScopes, key, newValue); verr != nil {
		var uce *engine.UniqueConstraintError
		if errors.As(verr, &uce) {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, uce.Error())}, true, nil
		}
		return sm.Result{}, true, verr
	}
	// Uniqueness was pre-validated above, so any error here is a genuine
	// storage fault and is correctly fatal.
	if err := s.updateIndexesOnWrite(batch, key, oldValue, newValue, indexed); err != nil {
		return sm.Result{}, true, err
	}
	return sm.Result{}, false, nil
}

// removeIndexesOnDelete removes every registered secondary index's entry
// for key, given the value it held before the delete, staging the deletes
// in batch with the record's own.
func (s *PebbleStateMachine) removeIndexesOnDelete(batch *pebble.Batch, key, oldValue []byte) error {
	if len(s.indexes) == 0 || len(oldValue) == 0 || statemachine.IsReservedKey(key) {
		return nil
	}
	var oldFields map[string]json.RawMessage
	if json.Unmarshal(oldValue, &oldFields) != nil {
		return nil
	}
	for name, idx := range s.updateIndexes(batch) {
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
// maintaining secondary indexes: an MVCC-compatible put or delete outside the
// form protocol.OpIndexedWrite, or a lease revoke deleting the keys bound to
// the lease. The index may no longer
// index every record in its scope, so the mark can no longer establish that
// a same-definition strict create is safe to skip: the next strict create
// rebuilds the index from its records and checks them for duplicates, as
// over a lenient build (pebbleHandleIndexCreate). The catalog record is
// rewritten without the flag in batch, so a reopened store or a snapshot
// recovery restores the index unmarked too; a failed Update restores the
// mark (stageIndexChange). The mark is replicated state and the writes that
// clear it are committed commands, so every member clears it alike.
func (s *PebbleStateMachine) dropStrictMarks(batch *pebble.Batch, key []byte) error {
	for name := range s.indexUniqueStrict {
		if !engine.KeyInScope(s.indexScopes[name], key) {
			continue
		}
		if err := unmarkCatalogStrict(batch, name); err != nil {
			return fmt.Errorf("pebble: clear the strict mark of index %q: %w", name, err)
		}
		restore := restoreMapEntry(s.indexUniqueStrict, name)
		delete(s.indexUniqueStrict, name)
		s.stageIndexChange(restore, nil)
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

// valueInBatch returns key's value as the apply batch sees it, or nil when the
// key is absent. Any other failure to read it is returned, classified as
// keyIsAbsentInBatch classifies it.
func (s *PebbleStateMachine) valueInBatch(batch *pebble.Batch, key []byte) ([]byte, error) {
	value, err := s.getKeyInBatch(batch, key)
	var notFound *kv.KeyNotFoundError
	if errors.As(err, &notFound) {
		return nil, nil
	}
	return value, err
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
