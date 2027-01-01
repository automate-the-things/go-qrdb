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

package engine

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/tidwall/btree"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	qrdberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/importstage"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Notification captures a single change event for delivery to the watch hub
// after the storage batch is committed.
type Notification struct {
	EventType service.EventType
	Key       []byte
	KV        *service.KeyValue
	PrevKV    *service.KeyValue
}

// mvccHandler processes a single decoded command within a storage batch.
// The handler receives the MVCC store, the lessor (may be nil), the batch,
// and the command payload. It returns the result, any watch notifications,
// and an error.
type mvccHandler func(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error)

// ---------------------------------------------------------------------------
// MVCCEngine
// ---------------------------------------------------------------------------

// MVCCEngine wraps an mvcc.Store and its subsystems (indexes, leases,
// watches, time-series) behind the Engine interface. It handles binary
// protocol decoding and dispatches to the appropriate store methods.
//
// Thread safety: Update() does not require a mutex for the MVCC store because
// LocalBackend (and the Raft apply loop) serialize Update() calls, and
// mvcc.Store and storage.Storage handle their own synchronization. The
// indexes/indexFields maps, however, are owned by the engine itself and are
// read by Lookup() concurrently with index create/drop in Update(); those
// maps -- indexes, indexFields and indexScopes -- are therefore guarded by
// indexMu (single-writer/multi-reader).
type MVCCEngine struct {
	store       *mvcc.Store
	stg         storage.Storage
	indexMu     sync.RWMutex
	indexes     map[string]index.Index
	indexFields map[string]string

	// indexScopes holds the key scope of each index by name: the byte prefix
	// every key it indexes must carry (see ComposeIndexScope). A nil entry is
	// an index with no derivable and no declared scope, which covers the whole
	// state machine. Guarded by indexMu with indexes and indexFields.
	indexScopes map[string][]byte

	// indexOwners holds the owner recorded for each index by name
	// (index.IndexConfig.Owner, go-qrdb#426). The empty string is the
	// explicit index API. Guarded by indexMu with the maps above.
	indexOwners map[string]string

	// indexValueTypes holds the term encoding each index was built with (see
	// IndexCreateValueType). Guarded by indexMu with the maps above.
	indexValueTypes map[string]index.IndexValueType

	// indexKeyOrderRecord marks, by name, each index a create carrying
	// protocol.IndexCreateOptions.KeyOrderRecord built, or rebuilt over such
	// an index: a later create of the name applies the revised rebuild rules
	// whether or not it carries the flag. A restored index takes the mark
	// from its catalog record. Guarded by indexMu with the maps above.
	indexKeyOrderRecord map[string]bool

	// indexUniqueStrict marks, by name, each unique value-ordered text index
	// a create carrying protocol.IndexCreateOptions.UniqueStrict built
	// (uniqueStrictBuild): that create refused duplicates and its backfill
	// skipped no entry, so the index holds one for every record in its
	// scope. A revised create without the flag -- one applied before
	// go-qrdb#2677 included -- can skip an entry, so the first strict create
	// over an unmarked unique index of its definition and encoding checks
	// the records and rebuilds it rather than report success. The catalog
	// record carries the flag, so a restored index takes the mark from it.
	// Guarded by indexMu with the maps above.
	indexUniqueStrict map[string]bool

	// readerIndexes is the index set readers (Lookup) see. The maps above
	// are the apply view: a create or drop changes them as it is applied,
	// so later entries of the same batch maintain the new set, but the
	// batch carrying its backfill or its clear commits only afterwards.
	// publishReaderIndexes copies the apply view here once the batch has
	// committed (the post-commit seam DeliverNotifications), so no reader
	// finds a definition ahead of its committed entries. A failed commit
	// never publishes; restoreIndexes rebuilds both views from storage.
	// indexPublishPending marks an apply view not yet published, and
	// indexRetired holds the indexes a rebuild or drop replaced, closed
	// once readers can no longer reach them. Guarded by indexMu.
	readerIndexes       map[string]index.Index
	indexPublishPending bool
	// readerIndexFields and readerIndexScopes are the field and the scope
	// of each index of readerIndexes, taken with it (holdReaderIndexes), so
	// a page checks its entries against the definition of the index it
	// read (readerIndexDefinition). Guarded by indexMu.
	readerIndexFields map[string]string
	readerIndexScopes map[string][]byte

	// clearedByDrop holds, by name, each index instance whose entries a drop
	// cleared in part: the drop of an index sharing its key range
	// (indexNamesOverlap) clears that whole range, the survivor's entries in
	// it included. A page of that instance is refused (pagingIndex) until a
	// create replaces it with one rebuilt from the records; the entry goes
	// once the published index set no longer holds the instance
	// (publishReaderIndexes). Guarded by indexMu.
	clearedByDrop map[string]clearedIndex

	// directIndexRemovals holds, by name, each index whose entries the
	// update being applied removed from committed storage directly, outside
	// its batch (noteDirectIndexRemovals): a batch that then fails to commit
	// leaves them gone beside records the store still holds, so resyncIndexes
	// marks them (clearedByDrop). UpdateEntries starts it empty. Only the
	// apply goroutine reads or writes it.
	directIndexRemovals map[string]struct{}

	// indexSetUnsettled is set when a batch that creates or drops an index
	// fails to commit (commitBatch): storage may have applied it anyway, so
	// the index set readers see may not describe the entries storage holds,
	// and every page is refused (pagingIndex) until resyncIndexes rebuilds
	// the set from the catalog. Guarded by indexMu.
	indexSetUnsettled bool

	// pageMu pairs a page's index definition with the storage it reads
	// (pagingIndex): a batch that creates or drops an index holds it for
	// writing from its commit until its index set is published
	// (commitBatch), and a page holds it for reading while it checks the
	// definition and takes its snapshot, never while it reads. Other index
	// reads do not take it. Taken before indexMu.
	pageMu sync.RWMutex

	// movePeakBufferedBytes is the most source bytes the last prefix move
	// (handleMovePrefix) held at once outside the storage batch and its
	// watch events: one page of source keys, one record under validation
	// and the writes the unique pre-check replays. It is written on the
	// apply path only and bounds what a large publish costs a replica.
	movePeakBufferedBytes int64
	indexRetired          []index.Index

	lessor *lease.Lessor
	logs   *vlog.Chain
	// applyRd is the committed-state reader of the update UpdateEntriesWith
	// is applying, nil outside one: the update's admitted view, so a seal
	// gate closing after the update was admitted cannot refuse its reads
	// mid-apply (#1804). Updates apply one at a time.
	applyRd    storage.Reader
	auditChain *audit.Chain
	hub        *watch.Hub
	ts         *timeseries.Storage
	logger     *logger.Logger

	// indexMgr owns every vector namespace's in-memory ANN index. Nil is a
	// valid, fully no-op configuration (every vector command still applies
	// to the replicated store exactly as it does with one configured;
	// WithMVCCVectorIndex is what the binding's owner gives this engine a
	// checkpoint directory and encryptor to get search answered from memory
	// instead of scanning the store).
	indexMgr *VectorIndexManager

	// updateHandlers maps op codes to their update handlers.
	updateHandlers map[byte]mvccHandler
}

// MVCCOption configures an MVCCEngine during construction.
type MVCCOption func(*MVCCEngine)

// WithMVCCLessor attaches a lessor to the engine for lease operations.
func WithMVCCLessor(lr *lease.Lessor) MVCCOption {
	return func(e *MVCCEngine) {
		e.lessor = lr
	}
}

// WithMVCCLogs attaches the state machine's log registry to the engine: the
// named verifiable logs protocol.OpVerifiableLog applies to, and the audit
// instance protocol.OpAuditAppend applies to. When unset, both opcodes are
// refused with *statemachine.ServiceNotConfiguredError exactly as a nil
// lessor refuses a lease opcode.
func WithMVCCLogs(l *vlog.Chain) MVCCOption {
	return func(e *MVCCEngine) {
		e.logs = l
		e.auditChain = audit.ChainOn(l)
	}
}

// WithMVCCWatchHub attaches a watch hub for delivering change notifications.
func WithMVCCWatchHub(hub *watch.Hub) MVCCOption {
	return func(e *MVCCEngine) {
		e.hub = hub
	}
}

// attachHistory attaches the engine's revision-index replayer to its watch
// hub, if it has one.
func (e *MVCCEngine) attachHistory() {
	if e.hub != nil {
		h := newMVCCHistoryAdapter(e.store)
		// History attaches with no batch being applied (start-up, the end
		// of a snapshot recovery): every committed change is with the
		// watchers, so the notified watermark starts at the current
		// revision. A recovery that moved the store past what the hub's
		// watches were handed cancels them first (AttachHistory).
		e.hub.AttachHistory(h, h.CurrentRevision())
	}
}

// WithMVCCTimeSeries attaches a time-series storage engine.
func WithMVCCTimeSeries(ts *timeseries.Storage) MVCCOption {
	return func(e *MVCCEngine) {
		e.ts = ts
	}
}

// WithMVCCLogger attaches a logger used when creating storage-backed
// secondary indexes. When not provided, a default error-level logger is
// used (see defaultLogger in kv_engine.go).
func WithMVCCLogger(log *logger.Logger) MVCCOption {
	return func(e *MVCCEngine) {
		e.logger = log
	}
}

// WithMVCCVectorIndex attaches a vector index manager configured with dir
// (the binding's vector-index checkpoint directory; empty disables
// checkpoint persistence, per docs/vectors/engineering.md "Checkpoints" --
// "a memory binding writes none") and enc (the binding's at-rest encryptor;
// nil is a valid, no-op encryptor, not a disabled one -- see
// atrest.New). Without this option the engine still applies every vector
// command to the replicated store identically; it simply has no in-memory
// index to search, keep warm, or checkpoint.
func WithMVCCVectorIndex(dir string, enc *atrest.Encryptor) MVCCOption {
	return func(e *MVCCEngine) {
		e.indexMgr = NewVectorIndexManager(dir, enc)
	}
}

// NewMVCCEngine creates a new MVCCEngine backed by the given storage.
// The MVCC store is initialized from the storage, loading any persisted
// revision and compacted markers. Options configure optional subsystems.
func NewMVCCEngine(stg storage.Storage, opts ...MVCCOption) (*MVCCEngine, error) {
	store, err := mvcc.New(stg)
	if err != nil {
		return nil, err
	}
	e := &MVCCEngine{
		store:       store,
		stg:         stg,
		indexes:     make(map[string]index.Index),
		indexFields: make(map[string]string),
		indexScopes: make(map[string][]byte),
		indexOwners: make(map[string]string),

		indexValueTypes:     make(map[string]index.IndexValueType),
		indexKeyOrderRecord: make(map[string]bool),
		indexUniqueStrict:   make(map[string]bool),
	}
	for _, opt := range opts {
		opt(e)
	}
	// The lessor's in-memory table is a cache of the lease table persisted in
	// this storage. Rebuild it from there, so a restart or a snapshot recovery
	// -- both of which build a fresh engine over storage the lessor has not
	// seen -- comes back with the same leases and the same key bindings it
	// had, rather than with keys that name leases nobody will ever revoke.
	if e.lessor != nil {
		if err := e.lessor.Restore(stg); err != nil {
			return nil, err
		}
	}
	// The replicated audit chain's head is kept in memory exactly like the
	// lessor's table, and for the same reason: a restart or a snapshot
	// recovery builds a fresh engine over storage the Chain has not seen.
	if e.auditChain != nil {
		if err := e.auditChain.Restore(stg); err != nil {
			return nil, err
		}
	}
	// The secondary-index maps are a cache of the index catalog in this
	// storage, for the same reason again: a reopened standalone store has no
	// log to replay the creates from, and a snapshot recovery does not replay
	// them either.
	if err := e.restoreIndexes(); err != nil {
		return nil, err
	}
	e.markRestoredIndexes()
	e.attachHistory()
	e.updateHandlers = e.buildUpdateHandlers()
	return e, nil
}

// Type returns the engine type identifier.
func (e *MVCCEngine) Type() string { return "mvcc" }

// Store returns the underlying MVCC store.
func (e *MVCCEngine) Store() *mvcc.Store { return e.store }

// Lessor returns the attached lessor. Returns nil if no lessor is configured.
func (e *MVCCEngine) Lessor() *lease.Lessor { return e.lessor }

// Logs returns the attached log registry. Returns nil if none is configured.
func (e *MVCCEngine) Logs() *vlog.Chain { return e.logs }

// AuditChain returns the audit instance of the attached log registry.
// Returns nil if no registry is configured.
func (e *MVCCEngine) AuditChain() *audit.Chain { return e.auditChain }

// TimeSeries returns the attached time-series storage. Returns nil if not
// configured.
func (e *MVCCEngine) TimeSeries() *timeseries.Storage { return e.ts }

// ---------------------------------------------------------------------------
// Update
// ---------------------------------------------------------------------------

// Update applies committed entries to the MVCC store using an atomic storage
// batch. Each entry is decoded using the extended wire protocol and dispatched
// to the appropriate handler. Watch notifications are delivered after the
// batch is committed.
//
// Update commits its own batch, which is how the raft-free composition
// (backend.LocalBackend) applies commands. That host keeps serving after a
// failed apply, unlike Raft, so a failed Update re-reads the durable lease
// table into the lessor: the lease changes it made in memory for a batch that
// never committed must not outlive the failure (resyncLessor).
func (e *MVCCEngine) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	if err := e.update(entries, results); err != nil {
		err = e.resyncLessor(err)
		err = e.resyncAuditChain(err)
		return e.resyncIndexes(err)
	}
	return nil
}

// update is Update's body: apply, persist the revision, commit.
func (e *MVCCEngine) update(entries []sm.Entry, results []sm.Result) error {
	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	notifications, vectorEffects, err := e.UpdateEntries(batch, entries, results)
	if err != nil {
		return err
	}

	// Persist revision counter in the same batch.
	rev := e.store.CurrentRevision()
	if rev > 0 {
		if err := batch.Set(mvcc.RevisionKey(), mvcc.EncodeRevision(rev)); err != nil {
			return err
		}
	}

	if err := e.commitBatch(batch, rev); err != nil {
		return err
	}

	e.DeliverNotifications(rev, notifications)
	e.ApplyVectorIndexEffects(vectorEffects)
	return nil
}

// commitBatch commits batch, whose writes reach revision rev, and marks rev
// committed. A batch that creates or drops an index commits under e.pageMu
// and publishes its index set before it releases it, so a page, which takes
// its definition and its snapshot under that lock (pagingIndex), never reads
// the entries one index set holds under the definitions of another; a batch
// that changes no index commits without it. Other index reads, which do not
// take e.pageMu, are served from the committed set throughout.
func (e *MVCCEngine) commitBatch(batch storage.Batch, rev int64) error {
	e.indexMu.RLock()
	lifecycle := e.indexPublishPending
	e.indexMu.RUnlock()
	if lifecycle {
		e.pageMu.Lock()
		defer e.pageMu.Unlock()
	}
	if err := batch.Commit(); err != nil {
		// Storage can apply a batch and still report its commit failed (a
		// sync failing after the write). Until resyncIndexes rebuilds the
		// index set from what storage holds, the set readers see may
		// describe entries the batch cleared, so pages are refused from
		// before e.pageMu is released (#2625, Codex P1 mvcc_engine.go:393).
		if lifecycle {
			e.indexMu.Lock()
			e.indexSetUnsettled = true
			e.indexMu.Unlock()
		}
		return err
	}
	e.store.MarkCommitted(rev)
	if lifecycle {
		e.publishReaderIndexes()
	}
	return nil
}

// resyncLessor rebuilds the lessor from the committed lease table after the
// apply that failed with applyErr, and returns applyErr. When the table
// cannot be read either, it returns a *LessorResyncError carrying both, so
// the caller learns the lessor may no longer match the store.
func (e *MVCCEngine) resyncLessor(applyErr error) error {
	if e.lessor == nil {
		return applyErr
	}
	if err := e.lessor.Restore(e.stg); err != nil {
		return &LessorResyncError{ApplyErr: applyErr, RestoreErr: err}
	}
	return applyErr
}

// resyncAuditChain rebuilds the replicated audit Chain's in-memory head from
// the committed audit table after the apply that failed with applyErr,
// mirroring resyncLessor exactly and for the same reason: the Chain's
// in-memory head for a batch that never committed must not outlive the
// failure.
func (e *MVCCEngine) resyncAuditChain(applyErr error) error {
	if e.auditChain == nil {
		return applyErr
	}
	if err := e.auditChain.Restore(e.stg); err != nil {
		return &AuditChainResyncError{ApplyErr: applyErr, RestoreErr: err}
	}
	return applyErr
}

// IndexResyncError is returned by MVCCEngine.Update when an apply failed and
// the secondary indexes could not then be rebuilt from the committed index
// catalog: the in-memory index set may describe creates or drops the store
// never committed.
type IndexResyncError struct {
	ApplyErr   error
	RestoreErr error
}

func (e *IndexResyncError) Error() string {
	return "engine: apply failed (" + e.ApplyErr.Error() + ") and the secondary indexes could not be rebuilt from storage: " + e.RestoreErr.Error()
}

// Unwrap returns both causes.
func (e *IndexResyncError) Unwrap() []error {
	return []error{e.ApplyErr, e.RestoreErr}
}

// resyncIndexes rebuilds the secondary-index maps from the committed index
// catalog after the apply that failed with applyErr, mirroring resyncLessor:
// an index a create published for a batch that never committed must not be
// served, and an index a failed drop unpublished must be served again.
//
// An index whose entries the update removed from committed storage directly
// (directIndexRemovals) is marked (clearedByDrop): the failed batch keeps the
// records those entries index, so its pages are refused until a create
// rebuilds it (#2625, Codex P1 mvcc_engine.go:978).
func (e *MVCCEngine) resyncIndexes(applyErr error) error {
	removed := e.directIndexRemovals
	e.directIndexRemovals = nil
	if err := e.restoreIndexes(); err != nil {
		return &IndexResyncError{ApplyErr: applyErr, RestoreErr: err}
	}
	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	for name := range removed {
		idx, ok := e.indexes[name]
		if !ok {
			continue
		}
		if e.clearedByDrop == nil {
			e.clearedByDrop = make(map[string]clearedIndex)
		}
		e.clearedByDrop[name] = clearedIndex{idx: idx, why: directRemovalFailed}
	}
	return applyErr
}

// restoreIndexes replaces the engine's secondary-index maps with the
// definitions the committed index catalog holds. Each record is the payload
// of the create that wrote it; the index is rebuilt through openIndex, as
// the create built it, but neither cleared nor backfilled: its entries are
// already in storage, written in the batch that wrote the record. The
// in-memory indexes it replaces are closed.
func (e *MVCCEngine) restoreIndexes() error {
	type restored struct {
		name, fieldName string
		opts            protocol.IndexCreateOptions
	}
	var defs []restored
	start, end := index.CatalogRange()
	it := e.stg.NewIterator(&storage.IteratorOptions{LowerBound: start, UpperBound: end})
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(it.Value())
		if err != nil {
			_ = it.Close()
			return err
		}
		defs = append(defs, restored{name: name, fieldName: fieldName, opts: opts})
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return err
	}
	if err := it.Close(); err != nil {
		return err
	}

	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	var closeErr error
	for _, idx := range e.indexes {
		if err := idx.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	for _, idx := range e.indexRetired {
		if err := idx.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	e.indexRetired = nil
	// The rebuilt set is the committed one: readers see it at once.
	defer func() {
		e.readerIndexes = nil
		e.readerIndexFields, e.readerIndexScopes = nil, nil
		e.indexPublishPending = false
	}()
	e.indexes = make(map[string]index.Index, len(defs))
	e.indexFields = make(map[string]string, len(defs))
	e.indexScopes = make(map[string][]byte, len(defs))
	e.indexOwners = make(map[string]string, len(defs))
	e.indexValueTypes = make(map[string]index.IndexValueType, len(defs))
	e.indexKeyOrderRecord = make(map[string]bool)
	e.indexUniqueStrict = make(map[string]bool)
	for _, d := range defs {
		idx, scope, err := e.openIndex(d.name, d.opts)
		if err != nil {
			return err
		}
		e.publishIndex(d.name, d.fieldName, idx, scope, d.opts)
	}
	// A restored index holds the entries in storage, as the one it replaces
	// did, so a drop that cleared that one in part cleared this one too: its
	// mark (clearedByDrop) moves to it, and its pages stay refused until a
	// create rebuilds it. A mark whose index the catalog no longer holds goes.
	for name, cleared := range e.clearedByDrop {
		idx, ok := e.indexes[name]
		if !ok {
			delete(e.clearedByDrop, name)
			continue
		}
		cleared.idx = idx
		e.clearedByDrop[name] = cleared
	}
	// The set now describes the committed catalog: pages may read it again.
	e.indexSetUnsettled = false
	return closeErr
}

// UpdateEntriesWith is UpdateEntries for an update whose committed-state
// reads go through rd rather than the engine's store: MVCCStateMachine passes
// the update's admitted view, as PebbleStateMachine's apply reads through the
// reader its Update admitted, so a seal gate closing after the update was
// admitted cannot refuse a read the update needs (#1804).
func (e *MVCCEngine) UpdateEntriesWith(rd storage.Reader, batch storage.Batch, entries []sm.Entry, results []sm.Result) ([]Notification, []vector.IndexEffect, error) {
	e.applyRd = rd
	defer func() { e.applyRd = nil }()
	return e.UpdateEntries(batch, entries, results)
}

// applyReader is the committed-state reader of the update being applied:
// the one UpdateEntriesWith was given, else the engine's store.
func (e *MVCCEngine) applyReader() storage.Reader {
	if e.applyRd != nil {
		return e.applyRd
	}
	return e.stg
}

// UpdateEntries dispatches entries to their handlers using the provided batch,
// without committing the batch. Returns the accumulated notifications for
// delivery after the caller commits the batch. MVCCStateMachine, which needs
// to inject Raft metadata (lastApplied) into the same batch before
// committing, calls it through UpdateEntriesWith.
func (e *MVCCEngine) UpdateEntries(batch storage.Batch, entries []sm.Entry, results []sm.Result) ([]Notification, []vector.IndexEffect, error) {
	var notifications []Notification
	var vectorEffects []vector.IndexEffect
	e.directIndexRemovals = nil

	// Every update stages its log writes afresh over what is committed; see
	// vlog.Chain.BeginUpdate.
	if e.logs != nil {
		e.logs.BeginUpdate()
	}

	for i, entry := range entries {
		cmd, err := protocol.DecodeCommand(entry.Cmd)
		if err != nil {
			// A committed entry this build cannot decode is divergence, not a
			// refusal: those bytes are already in the log on every replica.
			return nil, nil, err
		}

		// Read BEFORE the handler runs: a batch upsert's effect needs the
		// namespace's NextID as it stood before this command (see
		// vectorBatchUpsertPreNextID), which the handler's own write is
		// about to advance in this same batch.
		preNextID := vectorBatchUpsertPreNextID(batch, cmd)

		var result sm.Result
		var notifs []Notification
		handler, ok := e.updateHandlers[cmd.Op]
		if ok {
			if e.lessor != nil {
				e.lessor.Applying(entry.Index)
			}
			result, notifs, err = handler(e.store, e.lessor, batch, cmd.Payload)
		} else {
			err = &protocol.UnknownOpError{Op: cmd.Op}
		}

		// Classify before assigning. An absent capability -- an opcode this
		// engine has no handler for, a subsystem compiled out of this binary --
		// is answered in the result payload; anything else halts Apply. This
		// engine had NO classification at all until go-qrdb#520, so both of
		// those refusals reached Raft as fatal Apply failures and cost the
		// shard every subsequent linearizable read, on every engine sharing it.
		resolved, stop, applyErr := statemachine.ResolveApplyError(slog.Default(), entry.Index, result, err)
		if stop {
			return nil, nil, applyErr
		}
		// #nosec G602 -- the sm.StateMachine Update contract pre-allocates results with len(results) == len(entries), and i ranges over entries.
		results[i] = resolved

		// Notifications and index effects from a refused entry are
		// deliberately dropped: it mutated nothing, so there is nothing for a
		// watcher to observe and nothing for the in-memory index to apply.
		if err == nil {
			if len(notifs) > 0 {
				notifications = append(notifications, notifs...)
			}
			effects, eerr := vectorIndexEffects(batch, cmd.Op, cmd.Payload, result, preNextID)
			if eerr != nil {
				return nil, nil, eerr
			}
			vectorEffects = append(vectorEffects, effects...)
		}
	}

	return notifications, vectorEffects, nil
}

// exclusiveApplyOps are the opcodes whose handlers change, in place and while
// the batch is still being built, state that LookupAt reads beside the
// published snapshot: the index catalog (handleIndexCreate, handleIndexDrop
// replace e.indexes), the lessor's lease table (Grant, Revoke, KeepAlive,
// ApplyCheckpoints) and the compaction floors (CompactPrefixInBatch,
// CompactNodeKeyspaceInBatch and EraseKeyHistoryInBatch publish theirs before
// the batch commits) and the
// audit chain's head (audit.Chain.Append and Prune advance it in memory, and
// audit.Chain.Verify reads the head from there, not from the snapshot it is
// handed, so a verify beside a stalled append would match the old events
// against the new head and report a healthy chain broken).
var exclusiveApplyOps = map[byte]struct{}{
	protocol.OpAuditAppend:        {},
	protocol.OpIndexCreate:        {},
	protocol.OpIndexDrop:          {},
	protocol.OpLeaseGrant:         {},
	protocol.OpLeaseRevoke:        {},
	protocol.OpLeaseKeepAlive:     {},
	protocol.OpLeaseCheckpoint:    {},
	protocol.OpMVCCCompactPrefix:  {},
	protocol.OpMVCCCompactNode:    {},
	protocol.OpSwapErasingHistory: {},
}

// RequiresExclusiveApply reports whether entries must be applied with no
// reader running beside the build. It is decided from the entries and the
// committed state before UpdateEntries runs, so it must be called before it.
//
// An entry is exclusive when its opcode is in exclusiveApplyOps, or it is an
// OpGuarded whose inner command's is (commandRequiresExclusiveApply), or when the
// lessor holds any lease: every key write then may bind a key to a lease or
// release a binding (Lessor.Bind), and the lessor's bindings change in place
// too. A lease exists only once a grant has applied, which is itself
// exclusive, so with no lease no write can touch the lessor. An entry this
// build cannot decode is exclusive; UpdateEntries refuses it.
func (e *MVCCEngine) RequiresExclusiveApply(entries []sm.Entry) bool {
	if e.lessor != nil && e.lessor.Count() > 0 {
		return true
	}
	for _, entry := range entries {
		cmd, err := protocol.DecodeCommand(entry.Cmd)
		if err != nil {
			return true
		}
		if commandRequiresExclusiveApply(cmd.Op, cmd.Payload) {
			return true
		}
	}
	return false
}

// commandRequiresExclusiveApply classifies one command by the opcode its
// handler dispatches. OpGuarded's handler dispatches a nested command through
// updateHandlers (handleGuarded), so its inner command is decoded the way
// handleGuarded decodes it and classified in its place; a guarded payload that
// does not decode is exclusive, failing safe.
// DecodeGuarded refuses a nested guard, so this recurses at most once.
// OpIndexedWrite (handleIndexedWrite) nests a command too and needs no case:
// DecodeIndexedWrite accepts none of the opcodes in exclusiveApplyOps.
// OpBatch and OpTransaction nest only DecodedOp puts and deletes
// (validateDecodedOps), which reach the lessor only through Lessor.Bind and
// so are covered by RequiresExclusiveApply's any-live-lease rule.
func commandRequiresExclusiveApply(op byte, payload []byte) bool {
	if _, ok := exclusiveApplyOps[op]; ok {
		return true
	}
	switch op {
	case protocol.OpVerifiableLog:
		// An audit-instance append advances the tenant chain's in-memory
		// head before its batch publishes, as OpAuditAppend does.
		subtype, _, _, err := protocol.DecodeVerifiableLogCommand(payload)
		if err != nil {
			return true
		}
		return subtype == protocol.VerifiableLogSubtypeAuditAppend
	case protocol.OpGuarded:
		_, inner, err := protocol.DecodeGuarded(payload)
		if err != nil {
			return true
		}
		return commandRequiresExclusiveApply(inner[0], inner[1:])
	default:
		return false
	}
}

// ApplyVectorIndexEffects applies effects to the engine's vector index
// manager, after the batch that produced them has committed. Safe to call
// with no index manager configured or an empty slice.
func (e *MVCCEngine) ApplyVectorIndexEffects(effects []vector.IndexEffect) {
	e.indexMgr.ApplyEffects(effects)
}

// WarmVectorIndex populates the engine's vector index manager from the
// records already committed to its storage: for each namespace, a
// checkpoint if one validates, otherwise a full rebuild
// (docs/vectors/engineering.md "Open"). Call once, after construction and
// before serving vector reads. A no-op when no vector index manager is
// configured (WithMVCCVectorIndex).
func (e *MVCCEngine) WarmVectorIndex() error {
	return e.indexMgr.Warm(e.stg)
}

// VectorIndex returns the engine's vector index manager, or nil when
// WithMVCCVectorIndex was not given at construction.
func (e *MVCCEngine) VectorIndex() *VectorIndexManager {
	return e.indexMgr
}

// DeliverNotifications sends accumulated notifications to the watch hub.
// Called after a batch is committed. Safe to call with nil hub or empty slice.
func (e *MVCCEngine) DeliverNotifications(rev int64, notifications []Notification) {
	// The batch has committed: index creates and drops it applied become
	// visible to readers now, never ahead of their entries.
	e.publishReaderIndexes()
	if e.hub == nil {
		return
	}
	changes := make([]watch.Change, 0, len(notifications))
	for _, n := range notifications {
		switch n.EventType {
		case service.EventPut:
			changes = append(changes, watch.Change{Type: watch.EventPut, Key: n.Key, KV: n.KV, PrevKV: n.PrevKV})
		case service.EventDelete:
			changes = append(changes, watch.Change{Type: watch.EventDelete, Key: n.Key, KV: n.KV, PrevKV: n.PrevKV})
		}
	}
	// The batch's changes reach the watchers as a unit, each revision's
	// events in one response, and only then may a progress response report
	// rev (watch.Hub.Publish).
	e.hub.Publish(rev, changes)
}

// ---------------------------------------------------------------------------
// Lookup
// ---------------------------------------------------------------------------

// Lookup reads state from the MVCC store. Supports the following query types:
//   - service.MVCCGetQuery: returns *service.KeyValue for the latest value
//   - service.MVCCGetAtRevisionQuery: returns *service.KeyValue at a historical revision
//   - service.MVCCRangeQuery: returns *service.MVCCRangeResult with key-values and revision
//   - service.MVCCRevisionQuery: returns int64 current revision
//   - service.MVCCScanChangesQuery: returns *service.MVCCScanChangesResult with
//     the distinct keys mutated in a revision window, including deleted ones
//   - service.LeaseTimeToLiveQuery: returns *lease.Lease
//   - service.LeasesQuery: returns []*lease.Lease
//   - audit.QueryRequest: returns *audit.Page for the confined tenant and filter
//   - audit.VerifyRequest: returns *audit.ChainContinuityReport for the confined tenant
//   - service.IndexQueryRequest: returns []uint64 matching entity IDs
//   - service.IndexScanRequest: returns map[string][]uint64
//   - index.IndexPageRequest: returns *index.Page, reading at most Limit+1 entries
//   - service.IndexListRequest: returns []string of index names
//   - index.IndexDefinitionRequest: returns index.IndexDefinition of the named index
//   - service.TSQueryRequest: returns time-series data points
//   - service.TSAggregateRequest: returns aggregated results
//   - service.TSRichQueryRequest: returns rich query results
//   - service.TSGetRetentionRequest: returns retention policy
//   - service.TSListMetricsRequest: returns metric names
//   - *statemachine.PrefixQuery: returns map[string][]byte of matching keys
//   - kv.ListQuery: returns sorted []string of user keys
//   - []byte: returns value bytes (convenience for simple key lookup)
//   - string: returns value bytes (convenience for simple key lookup)
//
// Lookup reads live storage at the committed revision. A caller that must
// not see a commit before it is published -- a state machine whose readers
// run beside a synced commit -- reads through LookupAt instead.
func (e *MVCCEngine) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	return e.LookupAt(ctx, e.stg, e.store.CommittedRevision(), query)
}

// LookupAt answers query as Lookup does, reading every storage-backed answer
// through r, whose newest visible revision is rev: a storage snapshot paired
// with the revision committed when it was taken, so a read never combines one
// commit's data with another's revision. Secondary indexes and time series
// are stored beside the keys they describe and read through r too, so an
// index or time-series answer never shows a commit a KV read through r
// cannot see. Leases and the vector index answer from their own in-memory
// subsystems; the vector index takes a commit's effects only after that
// commit is published.
func (e *MVCCEngine) LookupAt(_ context.Context, r storage.Reader, rev int64, query interface{}) (interface{}, error) {
	switch q := query.(type) {
	case service.MVCCGetQuery:
		// See KVEngine.lookupKey for why vector keys are refused here rather
		// than merely left to the internal-key discovery guard, which
		// documents itself as not covering exact-key Get (go-qrdb
		// vector-replicated review, B3).
		if vector.IsForgedKey(q.Key) {
			return nil, &vector.ForgedKeyError{Key: q.Key}
		}
		return e.store.GetFrom(r, q.Key)

	case service.MVCCGetAtRevisionQuery:
		if vector.IsForgedKey(q.Key) {
			return nil, &vector.ForgedKeyError{Key: q.Key}
		}
		return e.store.GetAtRevisionFrom(r, q.Key, q.Revision)

	case service.MVCCRangeQuery:
		var opts []service.RangeOption
		if q.Revision != 0 {
			opts = append(opts, service.WithRevision(q.Revision))
		}
		if q.Limit != 0 {
			opts = append(opts, service.WithLimit(q.Limit))
		}
		if q.CountOnly {
			opts = append(opts, service.WithCountOnly())
		}
		if q.KeysOnly {
			opts = append(opts, service.WithKeysOnly())
		}
		if q.SortOrder != service.SortNone || q.SortTarget != service.SortByKey {
			opts = append(opts, service.WithSort(q.SortOrder, q.SortTarget))
		}
		if q.Page != nil {
			opts = append(opts, service.WithPage(*q.Page))
		}
		kvs, count, readRev, err := e.store.RangeFrom(r, rev, q.Start, q.End, opts...)
		if err != nil {
			return nil, err
		}
		return &service.MVCCRangeResult{KeyValues: kvs, Count: count, Revision: readRev}, nil

	case service.MVCCRevisionQuery:
		// The latest committed revision r shows: an open apply batch's
		// revisions are not readable yet, so reporting them lets a watch
		// cursor skip them.
		return rev, nil

	case service.MVCCScanChangesQuery:
		return e.scanChanges(r, rev, q)

	case service.CompactionStateQuery:
		return readCompactionState(r, compaction.RecordKey(q.Scope))

	case service.CompactionStatesQuery:
		return compactionStates(r)

	case service.ImportStageMetaQuery:
		return r.Get(importstage.MetaKey(q.SessionID))

	case service.ImportStageChunkQuery:
		return r.Get(importstage.ChunkKey(q.SessionID, q.Seq))

	case service.ImportStageOpenSessionsQuery:
		return countOpenImportSessions(r, q.TenantID)

	case service.LeaseTimeToLiveQuery:
		if e.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		// A lease absent from the Lessor's table is indistinguishable from
		// one that expired and was swept: the expiry sweeper
		// (pkg/lease/expiry.go) deletes an expired lease's entry outright
		// rather than tombstoning it, so by the time TimeToLive observes a
		// miss the two cases carry no distinguishing state to report
		// separately (go-qrdb#387). pkg/store's PebbleStateMachine answers
		// the same query type against the same Lessor type for the "pebble"
		// raft.sm_type, and translates the identical *lease.NotFoundError
		// the identical way -- see its Lookup. A follower's
		// *lease.StaleTTLError passes through: only the leader knows the
		// remaining TTL, and the service asks it.
		l, err := e.lessor.TimeToLive(q.ID)
		if err != nil {
			var nf *lease.NotFoundError
			if errors.As(err, &nf) {
				return nil, &service.LeaseNotFoundError{LeaseID: q.ID}
			}
			return nil, err
		}
		return l, nil

	case service.LeaseKeepAliveQuery:
		if e.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		l, err := e.lessor.RenewLocal(q.ID)
		if err != nil {
			var nf *lease.NotFoundError
			if errors.As(err, &nf) {
				return nil, &service.LeaseNotFoundError{LeaseID: q.ID}
			}
			return nil, err
		}
		return l, nil

	case service.LeaseCheckpointNowQuery:
		if e.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		answer, err := e.lessor.RequestCheckpoint()
		if err != nil {
			return nil, err
		}
		return answer, nil

	case service.LeasesQuery:
		if e.lessor == nil {
			return nil, &InvalidQueryError{Reason: "lessor not configured"}
		}
		return e.lessor.Leases(), nil

	case audit.QueryRequest:
		if e.auditChain == nil {
			return nil, &InvalidQueryError{Reason: "audit chain not configured"}
		}
		return e.auditChain.Query(r, q.TenantID, q.Filter)

	case audit.VerifyRequest:
		if e.auditChain == nil {
			return nil, &InvalidQueryError{Reason: "audit chain not configured"}
		}
		return e.auditChain.Verify(r, q.TenantID)

	case vlog.Request:
		if e.logs == nil {
			return nil, &InvalidQueryError{Reason: "log registry not configured"}
		}
		// Live storage takes a snapshot so the request's several reads see
		// one commit; a reader that is already a snapshot is read directly.
		if live, ok := r.(vlog.Snapshotter); ok {
			return vlog.ReadSnapshot(live, q)
		}
		return vlog.Read(r, q)

	case service.IndexQueryRequest:
		idx, err := e.readerIndex(q.IndexName)
		if err != nil {
			return nil, err
		}
		return idx.GetFrom(r, q.Value)

	case service.IndexScanRequest:
		idx, err := e.readerIndex(q.IndexName)
		if err != nil {
			return nil, err
		}
		return idx.ScanFrom(r, q.Start, q.End)

	case index.IndexPageRequest:
		if err := index.ValidatePageLimit(q.Limit); err != nil {
			return nil, err
		}
		target, rd, release, err := e.pagingIndex(q.IndexName, r)
		if err != nil {
			return nil, err
		}
		defer release()
		if pageReadHook != nil {
			pageReadHook(e, q.IndexName)
		}
		page, err := target.pager.PageFrom(rd, q.Start, q.End, q.After, q.Limit, IsSystemKey)
		if err != nil {
			return nil, err
		}
		if err := e.checkPageEntries(q.IndexName, target, rd, page); err != nil {
			return nil, err
		}
		return page, nil

	case index.IndexDefinitionRequest:
		e.indexMu.RLock()
		defer e.indexMu.RUnlock()
		if _, ok := e.readerIndexSet()[q.IndexName]; !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return index.IndexDefinition{Owner: e.indexOwners[q.IndexName], ValueType: e.indexValueTypes[q.IndexName]}, nil

	case service.IndexListRequest:
		e.indexMu.RLock()
		names := make([]string, 0, len(e.readerIndexSet()))
		for name := range e.readerIndexSet() {
			names = append(names, name)
		}
		e.indexMu.RUnlock()
		return names, nil

	case service.TSQueryRequest:
		if e.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return e.ts.View(r).Query(q.Metric, q.Start, q.End, q.Opts...)

	case service.TSAggregateRequest:
		if e.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return e.ts.View(r).Aggregate(q.Metric, q.Start, q.End, q.Func, q.Interval)

	case service.TSRichQueryRequest:
		if e.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return e.ts.View(r).QueryRich(q.Request)

	case service.TSGetRetentionRequest:
		if e.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return e.ts.View(r).GetRetentionPolicy(q.Metric)

	case service.TSListMetricsRequest:
		if e.ts == nil {
			return nil, &InvalidQueryError{Reason: "time-series storage not configured"}
		}
		return e.ts.View(r).ListMetrics(q.Prefix, q.Limit)

	case *statemachine.PrefixQuery:
		return e.lookupPrefix(r, q)

	case kv.ListQuery:
		return e.listKeys(r, q.Prefix)

	case []byte:
		if statemachine.IsReservedKey(q) {
			return nil, nil
		}
		if vector.IsForgedKey(q) {
			return nil, &vector.ForgedKeyError{Key: q}
		}
		result, err := e.store.GetFrom(r, q)
		if err != nil {
			var knf *mvcc.KeyNotFoundError
			if errors.As(err, &knf) {
				return nil, nil
			}
			return nil, err
		}
		return result.Value, nil

	case string:
		if statemachine.IsReservedKey([]byte(q)) {
			return nil, nil
		}
		if vector.IsForgedKey([]byte(q)) {
			return nil, &vector.ForgedKeyError{Key: []byte(q)}
		}
		result, err := e.store.GetFrom(r, []byte(q))
		if err != nil {
			var knf *mvcc.KeyNotFoundError
			if errors.As(err, &knf) {
				return nil, nil
			}
			return nil, err
		}
		return result.Value, nil

	case service.VectorSearchQuery:
		if e.indexMgr == nil {
			return nil, &InvalidQueryError{Reason: "vector index not configured"}
		}
		hits, err := e.indexMgr.Search(q.Namespace, q.Query, q.K)
		if err != nil {
			return nil, err
		}
		results := make([]service.VectorSearchHit, len(hits))
		for i, h := range hits {
			results[i] = service.VectorSearchHit{ID: h.ID, Distance: h.Distance}
		}
		return results, nil

	default:
		return nil, &InvalidQueryError{Reason: "unsupported query type"}
	}
}

// readerBoundIndex is a secondary index that answers through a caller's
// storage.Reader. LookupAt reads an index through the published snapshot its
// KV reads use, so an index answer never names a commit those reads cannot
// see (#1287); an index that can only read live storage cannot be.
// pageReadHook, when set by a test, runs in a page read of the index name
// once its definition is checked, before the page is read. The read holds
// no engine lock then.
var pageReadHook func(e *MVCCEngine, name string)

// directCreateHook, when set by a test, runs in a create of the index name
// applied without the index-catalog feature or Rescope once it has cleared
// and backfilled committed storage directly, before the index is published.
// The create holds no engine lock then.
var directCreateHook func(e *MVCCEngine, name string)

type readerBoundIndex interface {
	GetFrom(r storage.Reader, fieldValue []byte) ([][]byte, error)
	ScanFrom(r storage.Reader, start, end []byte) (map[string][][]byte, error)
}

var _ readerBoundIndex = (*index.StoragePebbleIndex)(nil)

// readerPagingIndex is an index that reads one bounded page through a
// caller's storage.Reader (SPEC row index-paging). It is a capability apart
// from readerBoundIndex, so an index that answers queries and scans need not
// page; a page of one that cannot is refused with *index.PageUnsupportedError,
// never scanned whole.
type readerPagingIndex interface {
	PageFrom(r storage.Reader, start, end, after []byte, limit int, skip func(key []byte) bool) (*index.Page, error)
}

var _ readerPagingIndex = (*index.StoragePebbleIndex)(nil)

// pagingIndex returns the named index as a readerPagingIndex, refusing an
// index that has no page with *index.PageUnsupportedError, or one that
// shares a key range with another index (pageOverlapError), with the reader
// its page reads through and the release the caller runs once it has read.
//
// A page reads the entries of the definition it checked, one commit's: the
// definition and the storage are taken together under e.pageMu, which a
// batch that creates or drops an index holds from its commit until its
// index set is published (commitBatch). Over live storage -- a standalone node's
// Lookup, which reads beside Update -- the reader is a snapshot taken under
// the lock, so a drop or a rebuild committed while the page reads changes
// nothing it reads (#2625, Codex P1 mvcc_engine.go:935); release closes it.
// A reader that is a snapshot already is read as given: its caller pairs it
// with the index set (MVCCStateMachine builds a batch that changes the set
// under the lock its Lookup holds). No lock is held while the page reads.
func (e *MVCCEngine) pagingIndex(name string, r storage.Reader) (pageTarget, storage.Reader, func(), error) {
	e.pageMu.RLock()
	defer e.pageMu.RUnlock()
	e.indexMu.RLock()
	defer e.indexMu.RUnlock()
	if e.indexSetUnsettled {
		return pageTarget{}, nil, nil, &index.PageUnsupportedError{IndexName: name, Reason: "a create or drop of an index failed to commit and the index set has not been rebuilt from storage since"}
	}
	indexes := e.readerIndexSet()
	idx, ok := indexes[name]
	if !ok {
		return pageTarget{}, nil, nil, &index.NotFoundError{Name: name}
	}
	if err := pageEncodingError(name, idx); err != nil {
		return pageTarget{}, nil, nil, err
	}
	pager, ok := idx.(readerPagingIndex)
	if !ok {
		return pageTarget{}, nil, nil, &index.PageUnsupportedError{IndexName: name}
	}
	configured, ok := idx.(interface{ Config() index.IndexConfig })
	if !ok {
		return pageTarget{}, nil, nil, &index.PageUnsupportedError{IndexName: name, Reason: "its entries cannot be checked against the records"}
	}
	if err := pageOverlapError(name, namesExcept(indexes, name)); err != nil {
		return pageTarget{}, nil, nil, err
	}
	if cleared, ok := e.clearedByDrop[name]; ok && cleared.idx == idx {
		return pageTarget{}, nil, nil, &index.PageUnsupportedError{IndexName: name, Reason: cleared.reason()}
	}
	field, scope := e.readerIndexDefinition(name)
	target := pageTarget{pager: pager, cfg: configured.Config(), field: field, scope: scope}
	live, ok := r.(vlog.Snapshotter)
	if !ok {
		return target, r, func() {}, nil
	}
	// A store that cannot read a bounded range is refused before a snapshot
	// of it is taken: a snapshot can copy the store whole, which is the read
	// a page promises not to make (lookupIndexPage).
	if !storage.IteratesBounded(r) {
		return pageTarget{}, nil, nil, &index.PageUnsupportedError{IndexName: name, Reason: "its storage cannot read a bounded range"}
	}
	snap, err := live.Snapshot()
	if err != nil {
		return pageTarget{}, nil, nil, fmt.Errorf("engine: page of index %q: snapshot storage: %w", name, err)
	}
	return target, snap, func() { _ = snap.Close() }, nil
}

// pageTarget is the index a page reads (pagingIndex), with the definition
// its entries are checked against (checkPageEntries): its configuration,
// the field it indexes and its composed key scope, all of the index set the
// page checked.
type pageTarget struct {
	pager readerPagingIndex
	cfg   index.IndexConfig
	field string
	scope []byte
}

// checkPageEntries refuses a page of name with *index.PageUnsupportedError
// when an entry it returns is not one the index's definition (target) gives
// the record it names, read through rd, the reader the page itself read:
// a plain put that overwrites an indexed JSON object with a value that is
// not JSON keeps the object's entries (updateIndexesBatch), so the entry
// names a value the record no longer holds, and a page must not return it
// as the index's own. The check is the KV engine's (pageEntryHeld), and
// reads only the records of the entries the page returns (#2625, Codex P1
// mvcc_engine.go:971).
func (e *MVCCEngine) checkPageEntries(name string, target pageTarget, rd storage.Reader, page *index.Page) error {
	for _, entry := range page.Entries {
		var record []byte
		kv, err := e.store.GetFrom(rd, entry.Key)
		var absent *mvcc.KeyNotFoundError
		switch {
		case errors.As(err, &absent):
		case err != nil:
			return fmt.Errorf("engine: page of index %q: read the record of an entry: %w", name, err)
		default:
			record = kv.Value
		}
		if !pageEntryHeld(target.cfg, target.field, target.scope, entry, record) {
			return &index.PageUnsupportedError{IndexName: name, Reason: "it holds an entry no stored record gives it, such as one a put that replaced an indexed record with a value that is not JSON left; create the index again to rebuild it"}
		}
	}
	return nil
}

// clearedIndex is an index instance whose entries were cleared in part
// (MVCCEngine.clearedByDrop, KVEngine.clearedIndexes), with the name of the
// index whose drop (dropped) or create (created) cleared them. Both are
// empty for an index a fresh engine restored from storage without an entry
// its records give it (markRestoredIndexes): what cleared it happened
// before the engine opened, and its name is gone.
type clearedIndex struct {
	idx     index.Index
	dropped string
	created string
	// why, when set, is the refusal itself: the index lost entries to its
	// own drop or create (selfClearedDrop, incompleteBackfill) rather than
	// to another index's.
	why string
}

// selfClearedDrop is why the pages of an index are refused whose own drop
// cleared its entries in committed storage and whose batch then failed to
// commit, leaving the definition (#2625, Codex P1 mvcc_engine.go:4243).
const selfClearedDrop = "a drop of this index cleared its entries and then failed to commit; drop and create the index again to rebuild it"

// incompleteBackfill is why the pages of an index are refused whose create
// could not write an entry its records give it (#2625, Codex P1
// kv_engine.go:1247).
const incompleteBackfill = "its create could not write every entry its records give it; drop and create the index again to rebuild it"

// directRemovalFailed is why the pages of an index are refused whose entries
// an update removed from committed storage directly, as a lease revoke does,
// and whose batch then failed to commit, keeping the records (#2625, Codex
// P1 mvcc_engine.go:978).
const directRemovalFailed = "an update removed entries of this index and then failed to commit, keeping their records; drop and create the index again to rebuild it"

// selfClearedCreate is why the pages of an index are refused whose entries
// a create of its name without the index catalog cleared in committed
// storage and whose batch then failed to commit, restoring its definition
// (#2625, Codex P1 mvcc_engine.go:3950).
const selfClearedCreate = "a create of this index's name cleared its entries and then failed to commit; drop and create the index again to rebuild it"

// reason is the refusal a page of the cleared index answers with.
func (c clearedIndex) reason() string {
	switch {
	case c.why != "":
		return c.why
	case c.dropped != "":
		return fmt.Sprintf("the drop of index %q, which shares its key range, cleared entries it holds; drop and create the index again to rebuild it", c.dropped)
	case c.created != "":
		return fmt.Sprintf("the create of index %q, which shares its key range, cleared entries it holds; drop and create the index again to rebuild it", c.created)
	}
	return "it was restored from storage without an entry one of its records gives it, as the create or drop of an index sharing its key range before this engine opened leaves it; drop and create the index again to rebuild it"
}

// markRestoredIndexes marks each index a fresh engine restored from the
// catalog without an entry its records give it (indexEntriesComplete) as
// cleared in part (clearedByDrop), so its pages are refused until a create
// rebuilds it. A drop clears the whole key range of its index, the entries
// of every live index sharing it included, and keeps the command form and
// the writes of the release before (#2625), so the mark it leaves is held in
// memory only: a restart or a snapshot recovery, which opens a fresh engine
// over the storage, loses it, and the dropped name is gone from the catalog.
// What the drop left is read back from the records and the entries instead,
// which every replica holding the same applied state holds alike, so an
// index no overlapping create or drop touched pages as before the restart
// (#2625, Codex P1 mvcc_engine.go:1117). An index whose pages are refused
// anyway (pageEncodingError) is not read, and one that cannot be read is
// marked. The caller holds no lock; the engine is not yet shared.
func (e *MVCCEngine) markRestoredIndexes() {
	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	targets := make(map[string]restoreTarget, len(e.indexes))
	for name, idx := range e.indexes {
		if t, ok := restoreTargetOf(name, idx, e.indexFields[name], e.indexScopes[name]); ok {
			targets[name] = t
		}
	}
	rev := e.store.CommittedRevision()
	value := func(key []byte) ([]byte, bool, error) {
		kvs, _, _, err := e.store.RangeFrom(e.stg, rev, key, nil)
		if err != nil || len(kvs) == 0 {
			return nil, false, err
		}
		return kvs[0].Value, true, nil
	}
	records := restoredRecords{
		value: value,
		each: func(visit func(key, value []byte) bool) error {
			// The live keys, one metadata record at a time: a Range of
			// the store would load every record first.
			iter := e.stg.NewIterator(&storage.IteratorOptions{LowerBound: mvcc.MetaLowerBound(), UpperBound: mvcc.MetaUpperBound()})
			defer func() { _ = iter.Close() }()
			var readErr error
			err := mvcc.ForEachMetaKeyInRange(iter, []byte{0x00}, nil, func(key []byte) bool {
				v, found, err := value(key)
				if err != nil {
					readErr = err
					return false
				}
				return !found || visit(key, v)
			})
			if err != nil {
				return err
			}
			return readErr
		},
	}
	for name := range indexesMissingEntries(targets, e.stg, records) {
		e.markClearedIndex(name, "")
	}
}

// markClearedByDrop records, before the drop of name clears its key range,
// every live index of the apply view whose entries lie in part in that
// range (clearedByDrop). The caller holds e.indexMu.
func (e *MVCCEngine) markClearedByDrop(name string) {
	for other := range namesExcept(e.indexes, name) {
		if indexNamesOverlap(name, other) {
			e.markClearedIndex(other, name)
		}
	}
}

// markClearedIndex records that the drop of dropped cleared entries the
// live index name holds (clearedByDrop). The caller holds e.indexMu.
func (e *MVCCEngine) markClearedIndex(name, dropped string) {
	if e.clearedByDrop == nil {
		e.clearedByDrop = make(map[string]clearedIndex)
	}
	e.clearedByDrop[name] = clearedIndex{idx: e.indexes[name], dropped: dropped}
}

// markClearedByCreate records, before a create of name clears its key range
// in committed storage directly (handleIndexCreate without the index-catalog
// feature or Rescope), every other index of the apply view, and of the set
// readers see, whose entries lie in part in that range (clearedByDrop): the
// backfill puts back only the entries of name. The caller holds e.indexMu
// for writing.
func (e *MVCCEngine) markClearedByCreate(name string) {
	if e.clearedByDrop == nil {
		e.clearedByDrop = make(map[string]clearedIndex)
	}
	for _, set := range []map[string]index.Index{e.indexes, e.readerIndexSet()} {
		for other, idx := range set {
			if other != name && indexNamesOverlap(name, other) {
				e.clearedByDrop[other] = clearedIndex{idx: idx, created: name}
			}
		}
	}
}

// readerIndex returns the named index as a readerBoundIndex.
func (e *MVCCEngine) readerIndex(name string) (readerBoundIndex, error) {
	e.indexMu.RLock()
	idx, ok := e.readerIndexSet()[name]
	e.indexMu.RUnlock()
	if !ok {
		return nil, &index.NotFoundError{Name: name}
	}
	rb, ok := idx.(readerBoundIndex)
	if !ok {
		return nil, &InvalidQueryError{Reason: "index " + name + " cannot read the published snapshot"}
	}
	return rb, nil
}

// listKeys returns a sorted slice of user keys matching the given prefix.
// It iterates the MVCC metadata namespace using canonical keyspace encoding
// to extract user keys.
func (e *MVCCEngine) listKeys(r storage.Reader, prefix string) ([]string, error) {
	iter := r.NewIterator(&storage.IteratorOptions{
		LowerBound: mvcc.MetaLowerBound(),
		UpperBound: mvcc.MetaUpperBound(),
	})
	defer func() { _ = iter.Close() }()

	// When the prefix lies inside a reserved namespace whose owner enumerates
	// it, skip the internal key filter so that subsystem can list its own
	// records.
	skipFilter := skipInternalKeyFilter(prefix)

	// Seeks per key length rather than walking the whole namespace; see
	// mvcc.ForEachMetaKeyInRange.
	var keys []string
	err := mvcc.ForEachMetaKeyWithPrefix(iter, []byte(prefix), func(userKey []byte) bool {
		userKeyStr := string(userKey)
		if skipFilter || !isInternalKey(userKeyStr) {
			keys = append(keys, userKeyStr)
		}
		return true
	})
	if err != nil {
		return nil, err
	}

	sort.Strings(keys)
	if keys == nil {
		keys = []string{}
	}
	return keys, nil
}

// lookupPrefix returns a map[string][]byte of all keys matching the prefix.
// It iterates the MVCC metadata namespace and reads the latest value for
// each matching key from the MVCC store.
func (e *MVCCEngine) lookupPrefix(r storage.Reader, q *statemachine.PrefixQuery) (map[string][]byte, error) {
	iter := r.NewIterator(&storage.IteratorOptions{
		LowerBound: mvcc.MetaLowerBound(),
		UpperBound: mvcc.MetaUpperBound(),
	})
	defer func() { _ = iter.Close() }()

	prefix := string(q.Prefix)
	skipFilter := skipInternalKeyFilter(prefix)

	result := make(map[string][]byte)
	count := 0
	err := mvcc.ForEachMetaKeyWithPrefix(iter, q.Prefix, func(userKey []byte) bool {
		if !skipFilter && isInternalKey(string(userKey)) {
			return true
		}
		kvResult, getErr := e.store.GetFrom(r, userKey)
		if getErr != nil || kvResult == nil {
			return true
		}
		result[string(userKey)] = kvResult.Value
		count++
		return q.Limit <= 0 || count < q.Limit
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ---------------------------------------------------------------------------
// Close
// ---------------------------------------------------------------------------

// Close releases all resources held by the engine. All registered indexes
// are closed. The underlying storage is not owned by the engine and must
// be closed by the caller.
func (e *MVCCEngine) Close(_ context.Context) error {
	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	for _, idx := range e.indexes {
		_ = idx.Close()
	}
	for _, idx := range e.indexRetired {
		_ = idx.Close()
	}
	e.indexRetired = nil
	return nil
}

// ---------------------------------------------------------------------------
// Handler dispatch table
// ---------------------------------------------------------------------------

// buildUpdateHandlers constructs the op code to handler dispatch map.
func (e *MVCCEngine) buildUpdateHandlers() map[byte]mvccHandler {
	return map[byte]mvccHandler{
		kv.OpPut:                      e.handleBaseKVPut,
		kv.OpPutIfAbsent:              e.handleBaseKVPutIfAbsent,
		kv.OpDelete:                   e.handleBaseKVDelete,
		protocol.OpMVCCPut:            e.handleMVCCPut,
		protocol.OpMVCCPutIfAbsent:    e.handleMVCCPutIfAbsent,
		protocol.OpMVCCDelete:         e.handleMVCCDelete,
		protocol.OpMVCCCompactPrefix:  handleMVCCCompactPrefix,
		protocol.OpMVCCCompactNode:    handleMVCCCompactNode,
		protocol.OpCompactionState:    handleCompactionState,
		protocol.OpImportStage:        handleImportStage,
		protocol.OpTransaction:        e.handleTransaction,
		protocol.OpCompareAndDelete:   e.handleCompareAndDelete,
		protocol.OpCompareAndSwap:     e.handleCompareAndSwap,
		protocol.OpSwapErasingHistory: e.handleSwapErasingHistory,
		protocol.OpGuarded:            e.handleGuarded,
		protocol.OpIndexedWrite:       e.handleIndexedWrite,
		protocol.OpBatch:              e.handleBatch,
		protocol.OpDeleteRange:        e.handleDeleteRange,
		protocol.OpMVCCMovePrefix:     e.handleMovePrefix,
		protocol.OpLeaseGrant:         handleLeaseGrant,
		protocol.OpLeaseRevoke:        e.handleLeaseRevoke,
		protocol.OpLeaseKeepAlive:     handleLeaseKeepAlive,
		protocol.OpLeaseCheckpoint:    handleLeaseCheckpoint,
		protocol.OpAuditAppend:        e.handleAuditAppend,
		protocol.OpVerifiableLog:      e.handleVerifiableLog,
		protocol.OpIndexCreate:        e.handleIndexCreate,
		protocol.OpIndexDrop:          e.handleIndexDrop,
		protocol.OpTSWrite:            e.handleTSWrite,
		protocol.OpTSWriteBatch:       e.handleTSWriteBatch,
		protocol.OpTSWritePoint:       e.handleTSWritePoint,
		protocol.OpTSDeleteSeries:     e.handleTSDeleteSeries,
		protocol.OpTSSetRetention:     e.handleTSSetRetention,
		protocol.OpTSApplyRetention:   e.handleTSApplyRetention,

		// Vector engine (docs/vectors/engineering.md "Target: the vector
		// engine"). Every handler is a plain function over the shared
		// storage.Batch (vector_handlers.go), not a method, so KVEngine's own
		// dispatch (buildExtHandlers, kv_engine.go) calls the identical logic.
		protocol.OpVectorNamespaceCreate:  adaptVectorHandler(applyVectorNamespaceCreate),
		protocol.OpVectorNamespaceDelete:  adaptVectorHandler(applyVectorNamespaceDelete),
		protocol.OpVectorUpsert:           adaptVectorHandler(applyVectorUpsert),
		protocol.OpVectorBatchUpsert:      adaptVectorHandler(applyVectorBatchUpsert),
		protocol.OpVectorDelete:           adaptVectorHandler(applyVectorDelete),
		protocol.OpVectorBatchDelete:      adaptVectorHandler(applyVectorBatchDelete),
		protocol.OpVectorUpdateMetadata:   adaptVectorHandler(applyVectorUpdateMetadata),
		protocol.OpVectorIndexReconfigure: adaptVectorHandler(applyVectorIndexReconfigure),
	}
}

// adaptVectorHandler lifts a vector apply function -- which only needs the
// batch and the payload -- into the mvccHandler shape MVCCEngine's dispatch
// table requires. It emits no notifications: the vector engine has no watch
// surface (docs/vectors/architecture.md "What this feature deliberately does
// not do").
func adaptVectorHandler(fn func(storage.Batch, []byte) (sm.Result, error)) mvccHandler {
	return func(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
		result, err := fn(batch, payload)
		return result, nil, err
	}
}

// A Raft state machine must never return a Go error from Update() for an
// outcome that is a deterministic consequence of valid client input (e.g. a
// unique-index violation, an invalid lease TTL, or an operation against a
// subsystem not configured on this SM): doing so halts lastApplied and stalls
// the whole group. Such outcomes are encoded into sm.Result.Data with their
// KIND (protocol.AppErrorKind) — statemachine.CapabilityResult for an absent
// subsystem, statemachine.RefusalResult for a subsystem's own refusal — and
// surfaced to the client as a typed error by service.checkResultError.

// decodedOpSupported reports whether executeDecodedOpWithNotify can execute
// op. It is the single definition of that set, so the pre-flight check below
// and the dispatch itself cannot drift apart.
func decodedOpSupported(op byte) bool {
	switch op {
	case protocol.OpMVCCPut, protocol.OpMVCCDelete:
		return true
	default:
		return false
	}
}

// validateTxnOps is validateDecodedOps for a transaction's executed branch,
// which may also read: a transaction answers an OpMVCCRange op itself
// (txnRead) rather than dispatching it, so a batch still refuses one.
func validateTxnOps(ops []protocol.DecodedOp) error {
	for _, op := range ops {
		if op.Type != protocol.OpMVCCRange && !decodedOpSupported(op.Type) {
			return &protocol.UnknownOpError{Op: op.Type}
		}
	}
	return nil
}

// validateDecodedOps rejects an operation set naming an operation this engine
// cannot execute, BEFORE any of it is applied.
//
// The batch and transaction handlers walk their operations applying each in
// turn into the caller's storage.Batch, so without this they refuse only on
// REACHING the unknown one, having already staged every operation before it --
// and the apply loop commits that batch regardless. While such a refusal
// halted Apply that was the lesser of two problems: the shard was poisoned
// anyway. Now that an unrecognised opcode is an application-level refusal the
// shard survives (go-qrdb#520), a partial write would become a lie the caller
// acts on: told the batch was refused, with half of it committed.
// pkg/statemachine closed the same hole for the same reason (go-qrdb#129,
// validateBatchOps).
//
// A batch is atomic or it is nothing.
func validateDecodedOps(ops []protocol.DecodedOp) error {
	for _, op := range ops {
		if !decodedOpSupported(op.Type) {
			return &protocol.UnknownOpError{Op: op.Type}
		}
	}
	return nil
}

// asAppErrResult converts a unique-constraint violation into a non-fatal
// application-error result. It returns (result, true, nil) when err is a
// *UniqueConstraintError, and (zero, false, err) for any other (genuinely
// fatal) error so the caller can return it to the Raft layer unchanged.
func asAppErrResult(err error) (sm.Result, bool, error) {
	var uce *UniqueConstraintError
	if errors.As(err, &uce) {
		return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, uce.Error())}, true, nil
	}
	return sm.Result{}, false, err
}

// writesFromOps extracts the puts and deletes of a decoded operation set, in
// op order, for batch unique-constraint pre-validation: the check replays them
// in that order so it admits exactly what ordered apply admits.
func writesFromOps(ops []protocol.DecodedOp) []indexedWrite {
	var writes []indexedWrite
	for _, op := range ops {
		switch op.Type {
		case protocol.OpMVCCPut:
			writes = append(writes, indexedWrite{Key: op.Key, Value: op.Value})
		case protocol.OpMVCCDelete:
			writes = append(writes, indexedWrite{Key: op.Key, Delete: true})
		}
	}
	return writes
}

// putsFromOps extracts the indexable puts from a decoded operation set for
// the legacy (unordered) unique pre-check.
func putsFromOps(ops []protocol.DecodedOp) []indexedPut {
	var puts []indexedPut
	for _, op := range ops {
		if op.Type == protocol.OpMVCCPut {
			puts = append(puts, indexedPut{Key: op.Key, Value: op.Value})
		}
	}
	return puts
}

// deleteKeysFromOps extracts the keys an operation set deletes, so the legacy
// unique pre-check can treat the unique values they hold as freed.
func deleteKeysFromOps(ops []protocol.DecodedOp) [][]byte {
	var keys [][]byte
	for _, op := range ops {
		if op.Type == protocol.OpMVCCDelete {
			keys = append(keys, op.Key)
		}
	}
	return keys
}

// checkUniqueForOps runs the unique pre-check a command's flags select: the
// ordered check (CheckUniqueViolationsBatch) when they carry
// protocol.CmdFlagOrderedUnique, else the legacy unordered check every command
// proposed before the cluster feature ordered-unique-check keeps, so an
// existing log replays unchanged.
func checkUniqueForOps(batch storage.Batch, indexes map[string]index.Index, indexFields map[string]string, indexScopes map[string][]byte, ops []protocol.DecodedOp, flags byte, prev func(key []byte) ([]byte, error)) error {
	if flags&protocol.CmdFlagOrderedUnique != 0 {
		return CheckUniqueViolationsBatch(batch, indexes, indexFields, indexScopes, writesFromOps(ops), prev)
	}
	return checkUniqueViolationsBatchUnordered(batch, indexes, indexFields, indexScopes, putsFromOps(ops), deleteKeysFromOps(ops))
}

// mvccPriorValueReader reads the value a key holds before an ordered set
// through batch (nil when absent), for the ordered unique pre-check.
func mvccPriorValueReader(s *mvcc.Store, batch storage.Batch) func(key []byte) ([]byte, error) {
	return func(key []byte) ([]byte, error) {
		kv, err := getInBatchAllowingAbsence(s, batch, key)
		if err != nil || kv == nil {
			return nil, err
		}
		return kv.Value, nil
	}
}

// ---------------------------------------------------------------------------
// Base KV handlers
// ---------------------------------------------------------------------------

// decodeBaseKVPut splits a base KV put payload, [keyLen:2 LE][key][value],
// into its key and value. kv.OpPut and kv.OpPutIfAbsent share this shape
// exactly (see kv.EncodePutIfAbsent) -- only the opcode and the guard differ --
// so both handlers decode through here.
func decodeBaseKVPut(payload []byte) (key, value []byte, err error) {
	keyLen, err := protocol.DecodeKeyLen(payload, len(payload)-2, "base kv put")
	if err != nil {
		return nil, nil, err
	}
	key = payload[2 : 2+keyLen]
	if verr := vector.RefuseForgedKeys(key); verr != nil {
		return nil, nil, verr
	}
	return key, payload[2+keyLen:], nil
}

// handleBaseKVPut processes a base KV Put command (kv.OpPut) by decoding the
// simple [keyLen:2 LE][key][value] payload and delegating to the MVCC store
// with leaseID=0. After writing, registered secondary indexes are updated.
func (e *MVCCEngine) handleBaseKVPut(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	return e.putBaseKV(s, lr, batch, payload, false)
}

// putBaseKV is the body of a base KV put. indexed is true for a put in the
// form protocol.OpIndexedWrite: a value that is not a JSON object then still
// removes the index entries of the value it replaces. A plain put keeps them,
// as the logs that hold one were applied.
func (e *MVCCEngine) putBaseKV(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte, indexed bool) (sm.Result, []Notification, error) {
	key, value, err := decodeBaseKVPut(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	prevKv, err := getInBatchAllowingAbsence(s, batch, key)
	if err != nil {
		return sm.Result{}, nil, err
	}

	// Read-only pre-check: reject a unique-index violation as a non-fatal
	// application error (no state written) rather than letting idx.Put return a
	// fatal error from the apply path, which would stall consensus.
	if verr := CheckUniqueViolation(batch, e.indexes, e.indexFields, e.indexScopes, key, value); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, nil, err
		}
		return sm.Result{}, nil, verr
	}

	// Apply index updates. Uniqueness was pre-validated above, so any error
	// here is a genuine storage fault and is correctly fatal.
	if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, value, prevKv, indexed); err != nil {
		return sm.Result{}, nil, err
	}

	kvResult, err := s.PutInBatch(batch, key, value, lease.NoLease, s.CurrentRevision()+1)
	if err != nil {
		return sm.Result{}, nil, err
	}
	s.SetRevision(kvResult.ModRevision)

	// A base KV put carries no lease, so the key leaves any lease its previous
	// value was bound to.
	if err := bindLease(lr, batch, key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	notifs := []Notification{{
		EventType: service.EventPut,
		Key:       key,
		KV:        kvResult,
		PrevKV:    prevKv,
	}}
	return sm.Result{Value: uint64(kvResult.ModRevision)}, notifs, nil
}

// handleBaseKVPutIfAbsent processes a base KV conditional put
// (kv.OpPutIfAbsent), storing only when the key is absent.
//
// The existence check runs here, inside the apply path, against the state this
// replica has applied up to this entry's log position -- the same input on
// every replica producing the same decision. Checking on the proposer and then
// proposing a plain Put would be a different operation, with a window in which
// two proposers both observe "absent" and both write.
//
// A declined write is a normal outcome reported through Result.Value
// (kv.ResultNotStored), never an error: the caller that lost the race got a
// correct answer, and an error here would stall consensus instead.
//
// It mirrors PebbleStateMachine's pebbleHandlePutIfAbsent, which is where this
// opcode's semantics are defined; without a handler here, every conditional
// write against an MVCC-engine-backed store -- including the metadata write
// service.TableService.CreateTable performs, and therefore every CREATE TABLE --
// failed the whole proposal with protocol.UnknownOpError.
func (e *MVCCEngine) handleBaseKVPutIfAbsent(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	key, value, err := decodeBaseKVPut(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	absent, getErr := keyIsAbsentInBatch(s, batch, key)
	if getErr != nil {
		return sm.Result{}, nil, getErr
	}
	if !absent {
		return sm.Result{Value: kv.ResultNotStored}, nil, nil
	}
	return e.putIfAbsentInBatch(s, lr, batch, key, value, lease.NoLease)
}

// handleCompareAndDelete removes a key only when its stored value still
// equals the expected one.
//
// The comparison runs inside the apply path against the state this replica
// has applied at this entry's log position, for the same reason the
// conditional put's guard does: comparing on the proposer and then proposing
// a plain delete leaves a window in which another caller legitimately claims
// the key, so the delete removes a value the proposer never observed
// (go-qrdb#41).
//
// A refused delete is reported through Result.Value, never as an error. A
// read FAULT is returned as an error, because deciding "no match" on a fault
// would leave the key here while peers that read successfully removed it.
func (e *MVCCEngine) handleCompareAndDelete(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	key, expected, err := protocol.DecodeCompareAndDelete(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if verr := vector.RefuseForgedKeys(key); verr != nil {
		return sm.Result{}, nil, verr
	}

	current, getErr := getInBatchAllowingAbsence(s, batch, key)
	if getErr != nil {
		return sm.Result{}, nil, getErr
	}
	if current == nil || !bytes.Equal(current.Value, expected) {
		return sm.Result{Value: protocol.ResultNotDeleted}, nil, nil
	}

	// The write half mirrors handleMVCCDelete exactly: a tombstone at a fresh
	// revision, lease detach, index retraction, and a DELETE notification
	// carrying the previous value.
	rev := s.CurrentRevision() + 1
	prevKv, derr := s.DeleteInBatch(batch, key, rev)
	if derr != nil {
		return sm.Result{}, nil, derr
	}
	s.SetRevision(rev)

	if err := bindLease(lr, batch, key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}
	if ierr := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, prevKv); ierr != nil {
		return sm.Result{}, nil, ierr
	}

	notifs := []Notification{{
		EventType: service.EventDelete,
		Key:       key,
		KV:        &service.KeyValue{Key: key, ModRevision: rev},
		PrevKV:    prevKv,
	}}
	return sm.Result{Value: protocol.ResultDeleted}, notifs, nil
}

// handleCompareAndSwap replaces a key's value only when the value visible in
// this batch still equals expected.
//
// The read uses getInBatchAllowingAbsence for the reason the guarded delete
// does: an earlier operation in the same batch is not yet visible to the
// store, so reading past it would evaluate the guard against a stale value and
// decide differently from a replica whose batch was split differently.
//
// An absent key is NOT created. A swap moves a record between two states, and
// there is no first state for a record that does not exist; creating here
// would also make this indistinguishable from OpMVCCPutIfAbsent.
//
// The LEASE SURVIVES the swap. This edits a value, and a value edit is not a
// reason to detach a lease the key already holds — dropping it would silently
// convert a leased key into a permanent one, which is a change to the record's
// lifetime that nobody asked for. The write half otherwise mirrors
// handleMVCCPut: unique pre-check, index update, a fresh revision, and a PUT
// notification carrying the previous value.
func (e *MVCCEngine) handleCompareAndSwap(s *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	return e.swap(s, batch, payload, false, false)
}

// handleSwapErasingHistory applies an OpSwapErasingHistory entry: the swap,
// and the removal of every earlier revision of the key into the same batch, so
// the two commit together. A swap that does not apply erases nothing.
func (e *MVCCEngine) handleSwapErasingHistory(s *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	res, refused, err := statemachine.SwapErasingHistoryRefusal(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if refused {
		return res, nil, nil
	}
	return e.swap(s, batch, payload, false, true)
}

// swap is the body of handleCompareAndSwap and handleSwapErasingHistory;
// indexed has the meaning it has in putBaseKV. With eraseHistory set, the key's earlier revisions go in the same batch and the
// notification carries no previous value: that value is what is destroyed.
func (e *MVCCEngine) swap(s *mvcc.Store, batch storage.Batch, payload []byte, indexed, eraseHistory bool) (sm.Result, []Notification, error) {
	key, expected, next, err := protocol.DecodeCompareAndSwap(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if verr := vector.RefuseForgedKeys(key); verr != nil {
		return sm.Result{}, nil, verr
	}

	current, getErr := getInBatchAllowingAbsence(s, batch, key)
	if getErr != nil {
		return sm.Result{}, nil, getErr
	}
	if current == nil || !bytes.Equal(current.Value, expected) {
		return sm.Result{Value: protocol.ResultNotSwapped}, nil, nil
	}

	// Read-only pre-check, as in handleMVCCPut: a unique-index violation is a
	// non-fatal application error, not a reason to stall consensus.
	if verr := CheckUniqueViolation(batch, e.indexes, e.indexFields, e.indexScopes, key, next); verr != nil {
		if res, handled, aerr := asAppErrResult(verr); handled {
			return res, nil, aerr
		}
		return sm.Result{}, nil, verr
	}
	if ierr := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, next, current, indexed); ierr != nil {
		return sm.Result{}, nil, ierr
	}

	kvResult, perr := s.PutInBatch(batch, key, next, current.LeaseID, s.CurrentRevision()+1)
	if perr != nil {
		return sm.Result{}, nil, perr
	}
	s.SetRevision(kvResult.ModRevision)

	prev := current
	if eraseHistory {
		if eerr := s.EraseKeyHistoryInBatch(batch, key, kvResult.ModRevision); eerr != nil {
			return sm.Result{}, nil, eerr
		}
		prev = nil
	}

	notifs := []Notification{{
		EventType: service.EventPut,
		Key:       key,
		KV:        kvResult,
		PrevKV:    prev,
	}}
	return sm.Result{Value: protocol.ResultSwapped}, notifs, nil
}

// handleIndexedWrite applies an OpIndexedWrite entry: the inner command, at
// the entry's revision, under the form's index rule (see putBaseKV). A put if
// absent replaces no value and a delete always removes its key's index
// entries, so those two have no indexed body and run as they do alone.
func (e *MVCCEngine) handleIndexedWrite(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	inner, err := protocol.DecodeIndexedWrite(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	switch inner[0] {
	case kv.OpPut:
		return e.putBaseKV(s, lr, batch, inner[1:], true)
	case protocol.OpMVCCPut:
		return e.putMVCC(s, lr, batch, inner[1:], true)
	case protocol.OpCompareAndSwap:
		return e.swap(s, batch, inner[1:], true, false)
	}
	handler, ok := e.updateHandlers[inner[0]]
	if !ok {
		return sm.Result{}, nil, &protocol.UnknownOpError{Op: inner[0]}
	}
	return handler(s, lr, batch, inner[1:])
}

// handleGuarded applies an OpGuarded entry. The guard is read through
// getInBatchAllowingAbsence -- the read handleCompareAndSwap uses, which sees
// the writes of earlier entries in the same batch -- and the inner command is
// dispatched through the same handler table, into the same batch, only when
// every compare holds. A refused guard is a successful application that
// changes nothing (see protocol.OpGuarded).
func (e *MVCCEngine) handleGuarded(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	compares, inner, err := protocol.DecodeGuarded(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	// No compare may read the reserved vector namespace, checked BEFORE the
	// guard is evaluated -- see the matching check and comment in
	// KVEngine.handleGuarded (go-qrdb vector-replicated review, B3-residual).
	if verr := vector.RefuseForgedKeys(statemachine.CompareKeys(compares)...); verr != nil {
		return sm.Result{}, nil, verr
	}
	// Checked BEFORE the guard is evaluated, and as a REFUSAL rather than
	// through the GuardReader below -- see pkg/store/pebble.go's
	// pebbleHandleGuarded for why: a reserved key reaching the reader
	// surfaces as *protocol.GuardReadError only on a genuine storage fault,
	// which halts apply, and a compare's result is observable to the
	// proposer regardless of outcome.
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(compares)...); refused {
		return res, nil, nil
	}
	refusedKey, ok, err := protocol.EvaluateGuard(compares, func(key []byte) ([]byte, error) {
		current, gerr := getInBatchAllowingAbsence(s, batch, key)
		if gerr != nil || current == nil {
			return nil, gerr
		}
		if current.Value == nil {
			// Present with an empty value: presence must not read as absence.
			return []byte{}, nil
		}
		return current.Value, nil
	})
	if err != nil {
		return sm.Result{}, nil, err
	}
	if !ok {
		return sm.Result{Data: protocol.EncodeGuardRefusal(refusedKey)}, nil, nil
	}
	handler, hok := e.updateHandlers[inner[0]]
	if !hok {
		return sm.Result{}, nil, &protocol.UnknownOpError{Op: inner[0]}
	}
	return handler(s, lr, batch, inner[1:])
}

// getInBatchAllowingAbsence reads a key inside the apply batch, reporting a
// MISSING key as a nil value and a key that could not be READ as an error.
//
// Every apply-path guard needs this distinction and none may improvise it. Only
// *mvcc.KeyNotFoundError means absent; anything else is a storage fault and
// goes back to the Raft layer. A fault folded into "absent" decides the guard
// as though the key were not there — and because the fault is LOCAL to one
// replica, replicas whose reads succeeded decide the same log entry the other
// way and the group diverges from an identical log (go-qrdb#41, go-qrdb#49).
//
// mvcc.Store.getFrom returns either an error or a non-nil KeyValue, so a nil
// value here means absent and nothing else.
func getInBatchAllowingAbsence(s *mvcc.Store, batch storage.Batch, key []byte) (*service.KeyValue, error) {
	kvResult, err := s.GetInBatch(batch, key)
	if err != nil {
		var notFound *mvcc.KeyNotFoundError
		if errors.As(err, &notFound) {
			return nil, nil
		}
		return nil, err
	}
	return kvResult, nil
}

// keyIsAbsentInBatch answers the existence guard both conditional-put handlers
// ask. It is getInBatchAllowingAbsence for callers that need only the verdict.
func keyIsAbsentInBatch(s *mvcc.Store, batch storage.Batch, key []byte) (bool, error) {
	kvResult, err := getInBatchAllowingAbsence(s, batch, key)
	if err != nil {
		return false, err
	}
	return kvResult == nil, nil
}

// putIfAbsentInBatch performs the write half of a conditional put whose
// absence guard has already passed, shared by the base-KV and MVCC opcodes:
// it pre-validates unique indexes, updates them, writes the value at a fresh
// revision, attaches any lease, and returns the resulting PUT notification.
//
// The returned Result carries kv.ResultStored on success, or the non-fatal
// application-error result of a unique-index violation (no state written) --
// which the caller returns verbatim, exactly as the unconditional put handlers
// do with theirs.
func (e *MVCCEngine) putIfAbsentInBatch(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, key, value []byte, leaseID int64) (sm.Result, []Notification, error) {
	// Read-only pre-check: reject a unique-index violation as a non-fatal
	// application error (no state written) rather than letting idx.Put return a
	// fatal error from the apply path, which would stall consensus.
	if verr := CheckUniqueViolation(batch, e.indexes, e.indexFields, e.indexScopes, key, value); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, nil, err
		}
		return sm.Result{}, nil, verr
	}

	// The guard established the key is absent, so there is no previous value
	// for the index update to retire, and none to report on the notification.
	if err := UpdateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, value, nil); err != nil {
		return sm.Result{}, nil, err
	}

	kvResult, err := s.PutInBatch(batch, key, value, leaseID, s.CurrentRevision()+1)
	if err != nil {
		return sm.Result{}, nil, err
	}
	s.SetRevision(kvResult.ModRevision)

	if err := bindLease(lr, batch, key, leaseID); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: kv.ResultStored}, []Notification{{
		EventType: service.EventPut,
		Key:       key,
		KV:        kvResult,
	}}, nil
}

// handleBaseKVDelete processes a base KV Delete command (kv.OpDelete) by
// decoding the simple [keyLen:2 LE][key] payload and delegating to the MVCC
// store. After deleting, registered secondary indexes are updated.
func (e *MVCCEngine) handleBaseKVDelete(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	keyLen, err := protocol.DecodeKeyLen(payload, len(payload)-2, "base kv delete")
	if err != nil {
		return sm.Result{}, nil, err
	}
	key := payload[2 : 2+keyLen]
	if err := vector.RefuseForgedKeys(key); err != nil {
		return sm.Result{}, nil, err
	}

	rev := s.CurrentRevision() + 1
	prevKv, err := s.DeleteInBatch(batch, key, rev)
	if err != nil {
		return sm.Result{}, nil, err
	}
	s.SetRevision(rev)

	if err := bindLease(lr, batch, key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, prevKv); err != nil {
		return sm.Result{}, nil, err
	}

	deleteKv := &service.KeyValue{
		Key:         key,
		ModRevision: rev,
	}
	notifs := []Notification{{
		EventType: service.EventDelete,
		Key:       key,
		KV:        deleteKv,
		PrevKV:    prevKv,
	}}
	return sm.Result{Value: uint64(rev)}, notifs, nil
}

// ---------------------------------------------------------------------------
// MVCC handlers
// ---------------------------------------------------------------------------

// handleMVCCPut processes an MVCC Put command. Allocates a new revision and
// writes the key-value pair with metadata into the batch. Registered
// secondary indexes are updated with field values extracted from the JSON
// value.
func (e *MVCCEngine) handleMVCCPut(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	return e.putMVCC(s, lr, batch, payload, false)
}

// putMVCC is the body of an MVCC put; indexed has the meaning it has in
// putBaseKV.
func (e *MVCCEngine) putMVCC(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte, indexed bool) (sm.Result, []Notification, error) {
	key, value, leaseID, err := protocol.DecodeMVCCPut(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if verr := vector.RefuseForgedKeys(key); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.LeaseRefusal(lr, leaseID); refused {
		return res, nil, nil
	}

	prevKv, err := getInBatchAllowingAbsence(s, batch, key)
	if err != nil {
		return sm.Result{}, nil, err
	}

	// Read-only pre-check: reject a unique-index violation as a non-fatal
	// application error (no state written) rather than letting idx.Put return a
	// fatal error from the apply path, which would stall consensus.
	if verr := CheckUniqueViolation(batch, e.indexes, e.indexFields, e.indexScopes, key, value); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, nil, err
		}
		return sm.Result{}, nil, verr
	}

	// Apply index updates. Uniqueness was pre-validated above, so any error
	// here is a genuine storage fault and is correctly fatal.
	if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, value, prevKv, indexed); err != nil {
		return sm.Result{}, nil, err
	}

	kvResult, err := s.PutInBatch(batch, key, value, leaseID, s.CurrentRevision()+1)
	if err != nil {
		return sm.Result{}, nil, err
	}
	s.SetRevision(kvResult.ModRevision)

	if err := bindLease(lr, batch, key, leaseID); err != nil {
		return sm.Result{}, nil, err
	}

	notifs := []Notification{{
		EventType: service.EventPut,
		Key:       key,
		KV:        kvResult,
		PrevKV:    prevKv,
	}}

	return sm.Result{Value: uint64(kvResult.ModRevision)}, notifs, nil
}

// handleMVCCPutIfAbsent processes an MVCC conditional put
// (protocol.OpMVCCPutIfAbsent), storing only when the key is absent.
//
// It shares protocol.DecodeMVCCPut with the unconditional handler because the
// payload shape is identical; only the opcode and the guard differ. See
// handleBaseKVPutIfAbsent for why the guard must run here, in the apply path,
// and why a declined write is a result rather than an error.
func (e *MVCCEngine) handleMVCCPutIfAbsent(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	key, value, leaseID, err := protocol.DecodeMVCCPut(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if verr := vector.RefuseForgedKeys(key); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.LeaseRefusal(lr, leaseID); refused {
		return res, nil, nil
	}

	absent, getErr := keyIsAbsentInBatch(s, batch, key)
	if getErr != nil {
		return sm.Result{}, nil, getErr
	}
	if !absent {
		return sm.Result{Value: kv.ResultNotStored}, nil, nil
	}
	return e.putIfAbsentInBatch(s, lr, batch, key, value, leaseID)
}

// handleMVCCDelete processes an MVCC Delete command. Allocates a new revision
// and writes a tombstone into the batch. Registered secondary indexes are
// updated to remove entries for the deleted key.
func (e *MVCCEngine) handleMVCCDelete(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	key, err := protocol.DecodeMVCCDelete(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if verr := vector.RefuseForgedKeys(key); verr != nil {
		return sm.Result{}, nil, verr
	}

	rev := s.CurrentRevision() + 1
	prevKv, err := s.DeleteInBatch(batch, key, rev)
	if err != nil {
		return sm.Result{}, nil, err
	}
	s.SetRevision(rev)

	if err := bindLease(lr, batch, key, lease.NoLease); err != nil {
		return sm.Result{}, nil, err
	}

	if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, prevKv); err != nil {
		return sm.Result{}, nil, err
	}

	deleteKv := &service.KeyValue{
		Key:         key,
		ModRevision: rev,
	}
	notifs := []Notification{{
		EventType: service.EventDelete,
		Key:       key,
		KV:        deleteKv,
		PrevKV:    prevKv,
	}}

	return sm.Result{Value: uint64(rev)}, notifs, nil
}

// handleMVCCCompactPrefix processes an OpMVCCCompactPrefix command: a
// compaction of the keys under one prefix -- one database's namespace, or the
// empty prefix of a shard that is one database's keyspace. The compaction is
// queued into the apply batch: it must see the revisions earlier entries in
// the same batch wrote, and it must become durable in the same commit as they
// do rather than one step ahead of them.
//
// A revision out of range is a deterministic consequence of the command, so it
// is answered with a compaction refusal in the result rather than a Go error,
// which would halt the group.
func handleMVCCCompactPrefix(s *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	prefix, revision, err := protocol.DecodeMVCCCompactPrefix(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	// The prefix is exactly one database's keyspace or nothing is compacted:
	// "acme/" would be every database of acme. The service checks this before
	// proposing; the state machine checks it again because the log, not the
	// proposer, is what every replica trusts. NodeScope names a record, not a
	// data prefix.
	if !compaction.ValidScope(string(prefix)) || string(prefix) == compaction.NodeScope {
		return compactionStateRefusal("mvcc compact: prefix is not one database's keyspace"), nil, nil
	}

	if err := s.CompactPrefixInBatch(batch, prefix, revision); err != nil {
		if refusal, ok := compactRefusal(err); ok {
			return sm.Result{Data: refusal}, nil, nil
		}
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: 1}, nil, nil
}

// handleMVCCCompactNode processes an OpMVCCCompactNode command: a compaction
// of the node keyspace, which skips every key with a database namespace. Like
// a prefix compaction it is queued into the apply batch, and an out-of-range
// revision is answered with a compaction refusal in the result.
func handleMVCCCompactNode(s *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	revision, err := protocol.DecodeMVCCCompactNode(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if err := s.CompactNodeKeyspaceInBatch(batch, revision); err != nil {
		if refusal, ok := compactRefusal(err); ok {
			return sm.Result{Data: refusal}, nil, nil
		}
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: 1}, nil, nil
}

// compactRefusal encodes the mvcc store's refusal of a compaction's revision
// as the protocol's compaction refusal, and reports false for any other error.
func compactRefusal(err error) ([]byte, bool) {
	var invalid *mvcc.CompactRevisionInvalidError
	if errors.As(err, &invalid) {
		return protocol.EncodeCompactRefusal(protocol.CompactRefusalInvalid, invalid.Revision, 0), true
	}
	var future *mvcc.CompactRevisionFutureError
	if errors.As(err, &future) {
		return protocol.EncodeCompactRefusal(protocol.CompactRefusalFuture, future.Requested, future.Current), true
	}
	var compacted *mvcc.RevisionCompactedError
	if errors.As(err, &compacted) {
		return protocol.EncodeCompactRefusal(protocol.CompactRefusalCompacted, compacted.Requested, compacted.Compacted), true
	}
	return nil, false
}

// ---------------------------------------------------------------------------
// Transaction and batch handlers
// ---------------------------------------------------------------------------

// handleTransaction processes a compare-and-swap transaction. Evaluates all
// compares against current state, then atomically executes the success or
// failure operation set at a single new revision.
//
// A compare read that FAILS is not a compare that missed. The read error used
// to be discarded here, which made a storage fault indistinguishable from an
// absent key — both arrived at mvcc.Evaluate as a nil value, and the branch was
// chosen on that nil. Since a fault is local to one replica, replicas that read
// the key successfully would run SuccessOps where the faulting replica ran
// FailureOps, from the same log entry: state-machine divergence, which is the
// one outcome a Raft state machine may never produce. Refusing to decide is
// correct precisely when the fault is non-deterministic, so the transaction
// returns the error and executes NEITHER branch (go-qrdb#49).
func (e *MVCCEngine) handleTransaction(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	txn, err := protocol.DecodeTransaction(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if txn.Flags&protocol.CmdFlagTxnExtended != 0 {
		return e.handleTxnExtended(s, lr, batch, &txn)
	}
	// Both sides: the write ops a branch would stage, AND the compares that
	// decide which branch runs. pkg/store's PebbleStateMachine already
	// refused the op side; this engine refused neither until this fix -- a
	// transaction's compare result is observable to the proposer (which
	// branch ran) regardless, so a compare against a reserved key is an
	// extraction oracle over state no caller may read directly, same as a
	// guarded write's compare.
	if res, refused := statemachine.ReservedKeyRefusal(append(statemachine.OpKeys(txn.SuccessOps), statemachine.OpKeys(txn.FailureOps)...)...); refused {
		return res, nil, nil
	}
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(txn.Compares)...); refused {
		return res, nil, nil
	}

	// No compare may read the reserved vector namespace, checked before any
	// compare is evaluated -- see the matching check and comment in
	// KVEngine.handleTransaction (go-qrdb vector-replicated review,
	// B3-residual).
	if verr := vector.RefuseForgedKeys(statemachine.CompareKeys(txn.Compares)...); verr != nil {
		return sm.Result{}, nil, verr
	}

	succeeded := true
	for _, dc := range txn.Compares {
		cmp := decodedCompareToService(dc)
		kvResult, getErr := getInBatchAllowingAbsence(s, batch, cmp.Key)
		if getErr != nil {
			return sm.Result{}, nil, getErr
		}
		if !mvcc.Evaluate(&cmp, kvResult) {
			succeeded = false
			break
		}
	}

	var ops []protocol.DecodedOp
	if succeeded {
		ops = txn.SuccessOps
	} else {
		ops = txn.FailureOps
	}

	// Pre-validate the OPCODES of the selected set first: an operation this
	// engine cannot execute refuses the whole transaction and stages nothing.
	if verr := validateTxnOps(ops); verr != nil {
		return sm.Result{}, nil, verr
	}
	// No operation in the selected branch may touch the reserved vector
	// namespace, checked before anything in it is staged (go-qrdb
	// vector-replicated review, B3, extended from KVEngine to MVCCEngine:
	// the same forgery is reachable through this engine's base-KV and MVCC
	// transaction path).
	if verr := vector.RefuseForgedKeys(statemachine.OpKeys(ops)...); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.OpsLeaseRefusal(lr, ops); refused {
		return res, nil, nil
	}

	// Pre-validate unique-index constraints for the whole selected op set
	// (read-only, delete-aware) so a violation rejects the transaction
	// atomically via a non-fatal application error — no partial writes, no
	// consensus stall.
	if verr := checkUniqueForOps(batch, e.indexes, e.indexFields, e.indexScopes, ops, txn.Flags, mvccPriorValueReader(s, batch)); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, nil, err
		}
		return sm.Result{}, nil, verr
	}

	rev := s.CurrentRevision() + 1
	// The read bound is decided before anything in the branch is staged:
	// the Update batch is shared by every entry and has no savepoint, so a
	// refusal after a staged write would apply that write.
	if res, _, refused, err := txnReadRefusal(s, batch, rev, ops, &txnWork{}); err != nil || refused {
		return res, nil, err
	}
	var notifs []Notification
	var reads []protocol.TxnReadResult
	if hasDecodedRead(ops) {
		reads = make([]protocol.TxnReadResult, len(ops))
	}
	wrote := false
	for i, op := range ops {
		if op.Type == protocol.OpMVCCRange {
			read, readErr := txnRead(s, batch, rev, op)
			if readErr != nil {
				return sm.Result{}, nil, readErr
			}
			reads[i] = read
			continue
		}
		opNotifs, opErr := e.executeDecodedOpWithNotify(s, lr, batch, op, rev, txn.Flags)
		if opErr != nil {
			return sm.Result{}, nil, opErr
		}
		notifs = append(notifs, opNotifs...)
		wrote = true
	}
	// Only a write advances the revision: a branch of reads alone leaves
	// the store where it was and reports the revision it observed, as an
	// etcd response header does.
	if wrote {
		s.SetRevision(rev)
	} else {
		rev = s.CurrentRevision()
	}

	data, err := protocol.EncodeTransactionResult(succeeded, reads)
	if err != nil {
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: uint64(rev), Data: data}, notifs, nil
}

// txnStep is one op of an extended transaction's selected branch, planned
// before anything is staged. A delete carries the live keys it removes, in
// key order; a nested transaction carries its own plan.
type txnStep struct {
	op     protocol.DecodedOp
	keys   [][]byte
	nested *txnPlan
}

// txnPlan is one level of an extended transaction: which branch its compares
// chose and the steps of that branch.
type txnPlan struct {
	succeeded bool
	steps     []txnStep
}

// handleTxnExtended applies an extended transaction entry
// (protocol.CmdFlagTxnExtended): ranged gets and deletes, puts with a lease,
// range_end and lease compares, nested branches and per-op prev_kv. Every
// compare, nested ones included, is decided against the state before the
// entry; every write is staged at one revision; the reply answers every op
// (protocol.EncodeTxnResult). Nothing is staged until every refusal check has
// passed, as in handleTransaction.
func (e *MVCCEngine) handleTxnExtended(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, txn *protocol.DecodedTransaction) (sm.Result, []Notification, error) {
	allCompares, allOps := txnTreeKeys(txn)
	if res, refused := statemachine.ReservedKeyRefusal(allOps...); refused {
		return res, nil, nil
	}
	if res, refused := statemachine.ReservedKeyRefusal(allCompares...); refused {
		return res, nil, nil
	}
	if verr := vector.RefuseForgedKeys(allCompares...); verr != nil {
		return sm.Result{}, nil, verr
	}

	cur := s.CurrentRevision()
	work := &txnWork{}
	plan, err := planTxn(s, batch, cur, txn, &txnOverlay{live: map[string]bool{}, puts: map[string]protocol.DecodedOp{}, work: work})
	if errors.Is(err, errTxnKeepAbsent) {
		return sm.Result{Data: protocol.EncodeTxnKeepRefusal()}, nil, nil
	}
	if res, refused := txnLimitRefusal(err); refused {
		return res, nil, nil
	}
	if err != nil {
		return sm.Result{}, nil, err
	}
	flat := plan.flatten(nil)
	if verr := validateTxnOps(flat); verr != nil {
		return sm.Result{}, nil, verr
	}
	if verr := vector.RefuseForgedKeys(statemachine.OpKeys(flat)...); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.OpsLeaseRefusal(lr, flat); refused {
		return res, nil, nil
	}
	if verr := checkUniqueForOps(batch, e.indexes, e.indexFields, e.indexScopes, flat, txn.Flags, mvccPriorValueReader(s, batch)); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, nil, err
		}
		return sm.Result{}, nil, verr
	}

	rev := cur + 1
	// A prev_kv write answers the value it replaces, so the reply budget
	// charges it as a read of that key just before the write.
	res, pages, refused, err := txnReadRefusal(s, batch, rev, withPrevKVReads(flat), work)
	if err != nil || refused {
		return res, nil, err
	}
	var notifs []Notification
	result, wrote, err := e.applyTxnPlan(s, lr, batch, rev, txn.Flags, plan, &pages, &notifs)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if wrote {
		s.SetRevision(rev)
	} else {
		rev = s.CurrentRevision()
	}
	data, err := protocol.EncodeTxnResult(result)
	if err != nil {
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: uint64(rev), Data: data}, notifs, nil
}

// txnTreeKeys returns the compare keys and op keys of a transaction and of
// every nested transaction in either branch.
func txnTreeKeys(txn *protocol.DecodedTransaction) (compares, ops [][]byte) {
	compares = append(compares, statemachine.CompareKeys(txn.Compares)...)
	for _, branch := range [][]protocol.DecodedOp{txn.SuccessOps, txn.FailureOps} {
		for _, op := range branch {
			if op.Type == protocol.OpMVCCTxn {
				if op.Txn != nil {
					c, o := txnTreeKeys(op.Txn)
					compares = append(compares, c...)
					ops = append(ops, o...)
				}
				continue
			}
			ops = append(ops, op.Key)
		}
	}
	return compares, ops
}

// txnOverlay is what the planned steps of an extended transaction change over
// the state before it: live holds the keys they put (true) or deleted
// (false), and puts the latest put of each key. stored is the key and value
// bytes the puts store, bounded once one of them keeps its value (keeps),
// and work what resolving the keeping puts costs.
type txnOverlay struct {
	live   map[string]bool
	puts   map[string]protocol.DecodedOp
	stored int64
	keeps  bool
	work   *txnWork
}

// store counts a resolved put of the branch that runs. Once a put of the
// entry keeps its value, the bytes the entry's puts store are held to
// service.MaxTxnStoredBytes: a kept value is not in the entry, so nothing
// else bounds how much a small one makes every replica hold and write. It is
// checked put by put, so at most one value past the bound is read.
func (o *txnOverlay) store(put protocol.DecodedOp) error {
	o.stored += int64(len(put.Key)) + int64(len(put.Value))
	o.keeps = o.keeps || put.Flags&protocol.OpFlagKeepValue != 0
	if o.keeps && o.stored > service.MaxTxnStoredBytes {
		return &txnLimitError{which: protocol.TxnLimitStoredBytes, limit: service.MaxTxnStoredBytes, need: o.stored}
	}
	return nil
}

// errTxnKeepAbsent is planTxn's answer to a put of the branch that runs that
// keeps the value or lease of an absent key.
var errTxnKeepAbsent = errors.New("mvcc: a transaction put keeps the value or lease of an absent key")

// resolveKeep returns op with the value and lease it keeps
// (protocol.OpFlagKeepValue, protocol.OpFlagKeepLease) filled in from its
// key, as the earlier steps of the entry left it.
func resolveKeep(s *mvcc.Store, batch storage.Batch, op protocol.DecodedOp, overlay *txnOverlay) (protocol.DecodedOp, error) {
	if op.Flags&(protocol.OpFlagKeepValue|protocol.OpFlagKeepLease) == 0 {
		return op, nil
	}
	var value []byte
	var leaseID int64
	if live, changed := overlay.live[string(op.Key)]; changed {
		if !live {
			return op, errTxnKeepAbsent
		}
		put := overlay.puts[string(op.Key)]
		value, leaseID = put.Value, put.LeaseID
	} else {
		current, err := getInBatchAllowingAbsence(s, batch, op.Key)
		if err != nil {
			return op, err
		}
		if current == nil {
			return op, errTxnKeepAbsent
		}
		if err := overlay.work.charge(1, int64(len(current.Value))); err != nil {
			return op, err
		}
		value, leaseID = current.Value, current.LeaseID
	}
	if op.Flags&protocol.OpFlagKeepValue != 0 {
		op.Value = value
	}
	if op.Flags&protocol.OpFlagKeepLease != 0 {
		op.LeaseID = leaseID
	}
	return op, nil
}

// planTxn decides a transaction's branch, and recursively its nested
// transactions' branches, against the state at revision cur, and resolves
// each delete to the live keys it removes and each put that keeps its key's
// value or lease to the one it keeps. overlay records what earlier steps of
// the entry put and deleted.
func planTxn(s *mvcc.Store, batch storage.Batch, cur int64, txn *protocol.DecodedTransaction, overlay *txnOverlay) (*txnPlan, error) {
	plan := &txnPlan{succeeded: true}
	for _, dc := range txn.Compares {
		ok, err := evaluateTxnCompare(s, batch, dc)
		if err != nil {
			return nil, err
		}
		if !ok {
			plan.succeeded = false
			break
		}
	}
	ops := txn.FailureOps
	if plan.succeeded {
		ops = txn.SuccessOps
	}
	plan.steps = make([]txnStep, len(ops))
	for i, op := range ops {
		step := txnStep{op: op}
		switch op.Type {
		case protocol.OpMVCCTxn:
			// The extended decoder fills op.Txn for every OpMVCCTxn or
			// rejects the command, so a nested op always has its transaction.
			nested, err := planTxn(s, batch, cur, op.Txn, overlay)
			if err != nil {
				return nil, err
			}
			step.nested = nested
		case protocol.OpMVCCDelete:
			keys, err := txnDeleteKeys(s, batch, op, overlay.live)
			if err != nil {
				return nil, err
			}
			for _, k := range keys {
				overlay.live[string(k)] = false
			}
			step.keys = keys
		case protocol.OpMVCCPut:
			put, err := resolveKeep(s, batch, op, overlay)
			if err != nil {
				return nil, err
			}
			if err := overlay.store(put); err != nil {
				return nil, err
			}
			step.op = put
			overlay.live[string(op.Key)] = true
			overlay.puts[string(op.Key)] = put
		}
		plan.steps[i] = step
	}
	return plan, nil
}

// evaluateTxnCompare decides one compare against the live state in batch. A range compare
// holds when every visible key in [key, range_end) satisfies it; an empty
// range compares as one absent key (every field 0). A range compare is
// decided key by key: a key's value is read only for a value compare, the
// first key that fails decides it, and no list of the range's keys is held.
func evaluateTxnCompare(s *mvcc.Store, batch storage.Batch, dc protocol.DecodedCompare) (bool, error) {
	cmp := decodedCompareToService(dc)
	if len(dc.RangeEnd) == 0 {
		kvResult, err := getInBatchAllowingAbsence(s, batch, dc.Key)
		if err != nil {
			return false, err
		}
		return mvcc.Evaluate(&cmp, kvResult), nil
	}
	holds, seen := true, false
	err := eachVisibleKey(s, batch, dc.Key, dc.RangeEnd, cmp.Target == service.CompareValue, func(kvResult *service.KeyValue) bool {
		seen = true
		holds = mvcc.Evaluate(&cmp, kvResult)
		return holds
	})
	if err != nil {
		return false, err
	}
	if !seen {
		return mvcc.Evaluate(&cmp, nil), nil
	}
	return holds, nil
}

// eachVisibleKey visits the keys live in batch in [key, end), without the
// reserved and forged keys no caller may see, one at a time until visit
// returns false (mvcc.Store.EachLiveInBatch). A transaction's compares are
// decided before any of its writes, so the live state is the state at cur.
func eachVisibleKey(s *mvcc.Store, batch storage.Batch, key, end []byte, withValue bool, visit func(*service.KeyValue) bool) error {
	return s.EachLiveInBatch(batch, key, end, withValue, func(kv *service.KeyValue) bool {
		if statemachine.IsReservedKey(kv.Key) || vector.IsForgedKey(kv.Key) {
			return true
		}
		return visit(kv)
	})
}

// txnDeleteKeys resolves a delete to the live keys it removes, in key order:
// the keys live at cur, as changed by the entry's earlier steps (overlay). An
// absent key deletes nothing.
func txnDeleteKeys(s *mvcc.Store, batch storage.Batch, op protocol.DecodedOp, overlay map[string]bool) ([][]byte, error) {
	if len(op.RangeEnd) == 0 && !op.Read.OpenEnd {
		if live, ok := overlay[string(op.Key)]; ok {
			if live {
				return [][]byte{op.Key}, nil
			}
			return nil, nil
		}
		kvResult, err := getInBatchAllowingAbsence(s, batch, op.Key)
		if err != nil || kvResult == nil {
			return nil, err
		}
		return [][]byte{op.Key}, nil
	}
	// A delete excluding SQLite leaves every key a database owns.
	del := newTxnDeletedRange(op)
	stored, _, err := txnMatchKeys(batch, op, 0, func(key string) bool { return !del.covers(key) })
	if err != nil {
		return nil, err
	}
	live := make(map[string]bool, len(stored))
	for _, key := range stored {
		live[key] = true
	}
	for k, isLive := range overlay {
		if del.covers(k) {
			live[k] = isLive
		}
	}
	keys := make([][]byte, 0, len(live))
	for k, isLive := range live {
		if isLive {
			keys = append(keys, []byte(k))
		}
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	return keys, nil
}

// flatten lists the ops the plan stages and reads, in order, with each
// delete as one single-key delete per live key and nested plans inlined.
func (p *txnPlan) flatten(out []protocol.DecodedOp) []protocol.DecodedOp {
	for _, step := range p.steps {
		switch {
		case step.nested != nil:
			out = step.nested.flatten(out)
		case step.op.Type == protocol.OpMVCCDelete:
			for _, k := range step.keys {
				out = append(out, protocol.DecodedOp{Type: protocol.OpMVCCDelete, Key: k, Flags: step.op.Flags})
			}
		default:
			out = append(out, step.op)
		}
	}
	return out
}

// withPrevKVReads inserts, before each prev_kv write, a read of its key, so
// the reply budget charges the value the write answers.
func withPrevKVReads(flat []protocol.DecodedOp) []protocol.DecodedOp {
	out := make([]protocol.DecodedOp, 0, len(flat))
	for _, op := range flat {
		if op.Type != protocol.OpMVCCRange && op.Flags&protocol.OpFlagPrevKV != 0 {
			out = append(out, protocol.DecodedOp{Type: protocol.OpMVCCRange, Key: op.Key})
		}
		out = append(out, op)
	}
	return out
}

// applyTxnPlan stages a planned branch at rev and answers each of its ops.
// pages holds the page of each sorted or bounded read still to answer, in
// the order the entry runs them, as txnReadRefusal selected them.
func (e *MVCCEngine) applyTxnPlan(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, rev int64, flags byte, plan *txnPlan, pages *[]txnPage, notifs *[]Notification) (*protocol.TxnResult, bool, error) {
	result := &protocol.TxnResult{Succeeded: plan.succeeded, Ops: make([]protocol.TxnOpResult, len(plan.steps))}
	wrote := false
	for i, step := range plan.steps {
		answer := &result.Ops[i]
		prevKV := step.op.Flags&protocol.OpFlagPrevKV != 0
		switch {
		case step.nested != nil:
			nested, nestedWrote, err := e.applyTxnPlan(s, lr, batch, rev, flags, step.nested, pages, notifs)
			if err != nil {
				return nil, false, err
			}
			answer.Txn = nested
			wrote = wrote || nestedWrote
		case step.op.Type == protocol.OpMVCCRange:
			if step.op.Read.Ordered() && !step.op.Read.CountOnly {
				page := (*pages)[0]
				*pages = (*pages)[1:]
				kvs, err := txnReadKeys(s, batch, rev, page.keys, step.op.Read.KeysOnly)
				if err != nil {
					return nil, false, err
				}
				answer.Kvs, answer.Count, answer.Matched = kvs, page.count, page.matched
				break
			}
			read, err := txnRead(s, batch, rev, step.op)
			if err != nil {
				return nil, false, err
			}
			answer.Kvs, answer.Count = read.Kvs, read.Count
		case step.op.Type == protocol.OpMVCCDelete:
			for _, k := range step.keys {
				if prevKV {
					prev, err := getInBatchAllowingAbsence(s, batch, k)
					if err != nil {
						return nil, false, err
					}
					if prev != nil {
						answer.PrevKvs = append(answer.PrevKvs, prev)
					}
				}
				opNotifs, err := e.executeDecodedOpWithNotify(s, lr, batch, protocol.DecodedOp{Type: protocol.OpMVCCDelete, Key: k}, rev, flags)
				if err != nil {
					return nil, false, err
				}
				*notifs = append(*notifs, opNotifs...)
				answer.Deleted++
				for _, n := range opNotifs {
					if n.PrevKV != nil {
						// A delete's count is the value bytes it removed.
						answer.Count += int64(len(n.PrevKV.Value))
					}
				}
				wrote = true
			}
		default:
			if prevKV {
				prev, err := getInBatchAllowingAbsence(s, batch, step.op.Key)
				if err != nil {
					return nil, false, err
				}
				if prev != nil {
					answer.PrevKvs = []*service.KeyValue{prev}
				}
			}
			opNotifs, err := e.executeDecodedOpWithNotify(s, lr, batch, step.op, rev, flags)
			if err != nil {
				return nil, false, err
			}
			*notifs = append(*notifs, opNotifs...)
			if step.op.Flags&protocol.OpFlagKeepValue != 0 {
				answer.KeptBytes = int64(len(step.op.Value))
			}
			wrote = true
		}
	}
	return result, wrote, nil
}

// hasDecodedRead reports whether ops holds a read, so a transaction without
// one keeps its one-byte result.
func hasDecodedRead(ops []protocol.DecodedOp) bool {
	for _, op := range ops {
		if op.Type == protocol.OpMVCCRange {
			return true
		}
	}
	return false
}

// txnReadRefusal decides, before any write of a transaction's executed
// branch is staged, whether the branch's reply could encode to more than
// service.MaxReplyBytes, and if so returns the refusal result.
//
// The reply is charged its framing (service.TxnReplyHeaderBytes, and
// service.TxnReplyOpBytes for every op of the branch) and, for each entry a
// read answers, service.TxnReplyKVBytes plus its key and value bytes. Each
// read is charged the entries it answers over the state before the branch
// plus the latest put staged ahead of it to each key in its range. That is
// never less than what the read answers once the branch runs: a branch
// writes only puts and deletes, so every key the read returns either holds
// the value its latest put wrote or holds the value it held before the
// branch. The staged puts are kept in an ordered map, so a read visits only
// the puts in its range and each visit is charged: the preflight is
// O(n log n) in the branch's ops. Each scan stops as soon as the running
// total passes the bound, so no answer larger than the bound is held. A
// failed read is returned as an error and fails the transaction.
//
// Selecting the page of a sorted or bounded read visits its whole range, so
// that is charged to work and refused past its bounds, and the pages are
// returned for the branch to answer from: each range is visited once.
func txnReadRefusal(s *mvcc.Store, batch storage.Batch, rev int64, ops []protocol.DecodedOp, work *txnWork) (sm.Result, []txnPage, bool, error) {
	total := int64(service.TxnReplyHeaderBytes) + int64(len(ops))*service.TxnReplyOpBytes
	if total > service.MaxReplyBytes {
		return txnReadRefusalResult(total), nil, true, nil
	}
	staged := txnStagedPuts{work: work}
	for _, op := range ops {
		if op.Type != protocol.OpMVCCRange {
			staged.stage(op)
			continue
		}
		if op.Flags&protocol.OpFlagReadOptions != 0 {
			var err error
			if total, err = staged.chargeShaped(s, batch, rev, op, total); err != nil {
				if res, refused := txnLimitRefusal(err); refused {
					return res, nil, true, nil
				}
				return sm.Result{}, nil, false, err
			}
			if total > service.MaxReplyBytes {
				return txnReadRefusalResult(total), nil, true, nil
			}
			continue
		}
		total = staged.charge(op, total)
		if total > service.MaxReplyBytes {
			return txnReadRefusalResult(total), nil, true, nil
		}
		var end []byte
		if len(op.RangeEnd) > 0 {
			end = op.RangeEnd
		}
		// Every entry costs at least TxnReplyKVBytes, so one past what the
		// remaining budget pays for is enough to tell it is crossed.
		// WithMaxResultBytes takes a positive bound; with none left, the
		// one entry the limit allows crosses it.
		remaining := service.MaxReplyBytes - total
		bounds := []service.RangeOption{service.WithLimit(remaining/service.TxnReplyKVBytes + 1)}
		if remaining > 0 {
			bounds = append(bounds, service.WithMaxResultBytes(remaining))
		}
		kvs, _, _, err := s.RangeInBatchAt(batch, rev, op.Key, end, bounds...)
		var tooLarge *service.RangeResultTooLargeError
		if errors.As(err, &tooLarge) {
			return txnReadRefusalResult(total + tooLarge.Read), nil, true, nil
		}
		if err != nil {
			return sm.Result{}, nil, false, err
		}
		for _, kv := range kvs {
			total += service.TxnReplyKVBytes + int64(len(kv.Key)) + int64(len(kv.Value))
		}
		if total > service.MaxReplyBytes {
			return txnReadRefusalResult(total), nil, true, nil
		}
	}
	return sm.Result{}, staged.pages, false, nil
}

// txnStagedPuts is the puts a transaction branch has staged so far, ordered
// by key.
type txnStagedPuts struct {
	puts btree.Map[string, txnStagedPut]
	// deletedKeys and deletedRanges are the deletes staged so far: a stored
	// key one covers is gone, unless a later put staged it again (puts).
	deletedKeys   map[string]struct{}
	deletedRanges []txnDeletedRange
	// work is charged what the sorted and bounded reads visit, and pages
	// are the pages they answer, in the order they run.
	work  *txnWork
	pages []txnPage
	// visited counts the staged entries reads were charged, for the tests.
	visited int
}

// txnStagedPut is what a branch's puts of one key leave: the reply bytes of
// the entry the latest answers (service.TxnReplyKVBytes plus its key and
// value), its value, and how many puts staged it since the last delete of
// the key, each a version.
type txnStagedPut struct {
	bytes  int64
	value  []byte
	writes int64
}

// txnDeletedRange is a ranged delete a branch staged: [start, end), or every
// key from start on when open, less the SQLite keys excludeSQLite leaves.
// A namespaced store's SQLite keys carry the database namespace
// (sqliteNamespace) before "sqlite/".
type txnDeletedRange struct {
	start, end      string
	open            bool
	excludeSQLite   bool
	sqliteNamespace string
}

// newTxnDeletedRange returns the range a ranged delete op removes.
func newTxnDeletedRange(op protocol.DecodedOp) txnDeletedRange {
	return txnDeletedRange{
		start:           string(op.Key),
		end:             string(op.RangeEnd),
		open:            op.Read.OpenEnd,
		excludeSQLite:   op.Read.ExcludeSQLite,
		sqliteNamespace: op.Read.SQLiteNamespace,
	}
}

// covers reports whether the delete removes key.
func (d txnDeletedRange) covers(key string) bool {
	if key < d.start || (!d.open && key >= d.end) {
		return false
	}
	return !d.excludeSQLite || !sqliteOwnedKey(key, d.sqliteNamespace)
}

// sqliteOwnedKey reports whether key belongs to a SQLite database, which
// only its VFS writes: less the namespace prefix of a namespaced store, a
// key sqlitevfs.DatabaseOfKey owns.
func sqliteOwnedKey(key, namespace string) bool {
	if !strings.HasPrefix(key, namespace) {
		return false
	}
	_, owned := sqlitevfs.DatabaseOfKey([]byte(key[len(namespace):]))
	return owned
}

// stage records a write op of the branch: a put replaces the entry of its
// key, and a delete removes the entries it covers and marks the stored keys
// it covers gone, so a read after it is charged none of them.
func (p *txnStagedPuts) stage(op protocol.DecodedOp) {
	switch op.Type {
	case protocol.OpMVCCPut:
		earlier, _ := p.puts.Get(string(op.Key))
		p.puts.Set(string(op.Key), txnStagedPut{
			bytes:  service.TxnReplyKVBytes + int64(len(op.Key)) + int64(len(op.Value)),
			value:  op.Value,
			writes: earlier.writes + 1,
		})
	case protocol.OpMVCCDelete:
		if len(op.RangeEnd) == 0 && !op.Read.OpenEnd {
			p.puts.Delete(string(op.Key))
			if p.deletedKeys == nil {
				p.deletedKeys = make(map[string]struct{})
			}
			p.deletedKeys[string(op.Key)] = struct{}{}
			return
		}
		d := newTxnDeletedRange(op)
		var gone []string
		p.puts.Ascend(d.start, func(key string, _ txnStagedPut) bool {
			if !d.open && key >= d.end {
				return false
			}
			if d.covers(key) {
				gone = append(gone, key)
			}
			return true
		})
		for _, key := range gone {
			p.puts.Delete(key)
		}
		p.deletedRanges = append(p.deletedRanges, d)
	}
}

// deleted reports whether a staged delete removed the stored key; a staged
// put of it is answered from puts instead.
func (p *txnStagedPuts) deleted(key string) bool {
	if _, ok := p.deletedKeys[key]; ok {
		return true
	}
	for _, d := range p.deletedRanges {
		if d.covers(key) {
			return true
		}
	}
	return false
}

// charge adds to total the staged entries a read op answers for -- the key
// itself for a get, [Key, RangeEnd) for a range, where a range end of a
// single 0x00 byte is etcd's "every key from Key on" -- and stops as soon
// as total passes service.MaxReplyBytes.
func (p *txnStagedPuts) charge(read protocol.DecodedOp, total int64) int64 {
	if len(read.RangeEnd) == 0 {
		if put, ok := p.puts.Get(string(read.Key)); ok {
			p.visited++
			total += put.bytes
		}
		return total
	}
	toEnd := bytes.Equal(read.RangeEnd, []byte{0})
	end := string(read.RangeEnd)
	p.puts.Ascend(string(read.Key), func(key string, put txnStagedPut) bool {
		if !toEnd && key >= end {
			return false
		}
		p.visited++
		total += put.bytes
		return total <= service.MaxReplyBytes
	})
	return total
}

// chargeShaped adds to total the reply bytes of a read carrying
// protocol.ReadOptions, charging only the answer the read asked for: none for
// a count-only read; for the rest, the first Limit keys in byte order of
// those the read matches (stored and staged alike), each at its key alone
// for a keys-only read, else at its key and value. A staged put is charged
// at the entry it stages. A read that sorts or bounds its keys is charged
// the page it answers in its own order (chargeOrdered). It stops as soon as total passes
// service.MaxReplyBytes.
func (p *txnStagedPuts) chargeShaped(s *mvcc.Store, batch storage.Batch, rev int64, read protocol.DecodedOp, total int64) (int64, error) {
	if read.Read.CountOnly {
		return total, nil
	}
	if read.Read.Ordered() {
		return p.chargeOrdered(s, batch, rev, read, total)
	}
	// The stored keys a staged delete removed are not read; the first
	// Limit of the rest, with the staged puts, hold the first Limit of the
	// read.
	stored, _, err := txnMatchKeys(batch, read, read.Read.Limit, p.deleted)
	if err != nil {
		return total, err
	}
	// cost is each matched key's entry bytes; -1 marks a stored key whose
	// value is read only if the limit keeps it.
	cost := make(map[string]int64, len(stored))
	keys := make([]string, 0, len(stored))
	for _, key := range stored {
		cost[key] = -1
		keys = append(keys, key)
	}
	p.ascendRead(read, func(key string, put txnStagedPut) bool {
		if _, ok := cost[key]; !ok {
			keys = append(keys, key)
		}
		cost[key] = put.bytes
		return true
	})
	sort.Strings(keys)
	if read.Read.Limit > 0 && int64(len(keys)) > read.Read.Limit {
		keys = keys[:read.Read.Limit]
	}
	for _, key := range keys {
		n := cost[key]
		switch {
		case read.Read.KeysOnly:
			n = service.TxnReplyKVBytes + int64(len(key))
		case n < 0:
			if n, err = txnStoredEntryBytes(s, batch, rev, key); err != nil {
				return total, err
			}
		}
		total += n
		if total > service.MaxReplyBytes {
			return total, nil
		}
	}
	return total, nil
}

// txnStoredEntryBytes is the reply bytes of a stored key's entry, its value
// included.
func txnStoredEntryBytes(s *mvcc.Store, batch storage.Batch, rev int64, key string) (int64, error) {
	kvs, _, _, err := s.RangeInBatchAt(batch, rev, []byte(key), nil)
	if err != nil {
		return 0, err
	}
	n := service.TxnReplyKVBytes + int64(len(key))
	if len(kvs) == 1 {
		n += int64(len(kvs[0].Value))
	}
	return n, nil
}

// ascendRead visits, in key order, the staged puts a read covers: its key
// alone for a get, else [Key, RangeEnd), or every key from Key on for an open
// end (protocol.ReadOptions.OpenEnd, or etcd's single 0x00 range end). It
// stops at the first visit that returns false.
func (p *txnStagedPuts) ascendRead(read protocol.DecodedOp, visit func(key string, put txnStagedPut) bool) {
	if len(read.RangeEnd) == 0 && !read.Read.OpenEnd {
		if put, ok := p.puts.Get(string(read.Key)); ok {
			p.visited++
			visit(string(read.Key), put)
		}
		return
	}
	end := string(read.RangeEnd)
	p.puts.Ascend(string(read.Key), func(key string, put txnStagedPut) bool {
		if !read.Read.OpenEnd && key >= end {
			return false
		}
		p.visited++
		return visit(key, put)
	})
}

// txnReadEnd is the exclusive end of the keys a read or delete carrying
// options covers: nil through the end of the keyspace, and just past its key
// for a single-key op.
func txnReadEnd(op protocol.DecodedOp) []byte {
	switch {
	case op.Read.OpenEnd:
		return nil
	case len(op.RangeEnd) == 0:
		return append(bytes.Clone(op.Key), 0)
	}
	return op.RangeEnd
}

// txnMatchKeys enumerates the live keys a transaction read or delete
// matches in batch from the store's metadata alone, reading no value: count
// is every match skip does not drop, and keys are, in byte order, none for a
// negative limit, all of them for 0, else the first limit. The reserved and
// forged keys no caller may see never match. Only the keys answered are
// held, so a count or a short page over a large range holds nothing of the
// rest; the store visits a range by key length and then by bytes, so a
// limit keeps the smallest keys seen so far.
func txnMatchKeys(batch storage.Batch, op protocol.DecodedOp, limit int64, skip func(key string) bool) ([]string, int64, error) {
	iter := batch.NewIterator(&storage.IteratorOptions{LowerBound: mvcc.MetaLowerBound(), UpperBound: mvcc.MetaUpperBound()})
	defer func() { _ = iter.Close() }()
	var count int64
	var page txnKeyHeap
	err := mvcc.ForEachMetaKeyInRange(iter, op.Key, txnReadEnd(op), func(k []byte) bool {
		if statemachine.IsReservedKey(k) || vector.IsForgedKey(k) {
			return true
		}
		key := string(k)
		if skip != nil && skip(key) {
			return true
		}
		count++
		switch {
		case limit < 0:
		case limit == 0 || int64(len(page)) < limit:
			heap.Push(&page, key)
		case key < page[0]:
			page[0] = key
			heap.Fix(&page, 0)
		}
		return true
	})
	if err != nil {
		return nil, 0, err
	}
	keys := []string(page)
	sort.Strings(keys)
	return keys, count, nil
}

// txnKeyHeap is a max-heap of keys: the first keys of a limited read, its
// largest on top to be replaced by a smaller one.
type txnKeyHeap []string

func (h txnKeyHeap) Len() int           { return len(h) }
func (h txnKeyHeap) Less(i, j int) bool { return h[i] > h[j] }
func (h txnKeyHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

// Push implements heap.Interface.
func (h *txnKeyHeap) Push(x any) {
	if k, ok := x.(string); ok {
		*h = append(*h, k)
	}
}

// Pop implements heap.Interface.
func (h *txnKeyHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// txnReadShaped answers a read carrying protocol.ReadOptions. Its count is
// every visible key it matches; it answers the first Limit of them in byte
// order, without values for keys-only and none at all for count-only. Only
// the values of the keys it answers are read.
func txnReadShaped(s *mvcc.Store, batch storage.Batch, rev int64, op protocol.DecodedOp) (protocol.TxnReadResult, error) {
	limit := op.Read.Limit
	if op.Read.CountOnly {
		limit = -1
	}
	keys, count, err := txnMatchKeys(batch, op, limit, nil)
	if err != nil {
		return protocol.TxnReadResult{}, err
	}
	if op.Read.CountOnly {
		return protocol.TxnReadResult{Count: count}, nil
	}
	kvs, err := txnReadKeys(s, batch, rev, keys, op.Read.KeysOnly)
	if err != nil {
		return protocol.TxnReadResult{}, err
	}
	return protocol.TxnReadResult{Kvs: kvs, Count: count}, nil
}

// txnReadKeys reads the entries of keys, in their order, without values for
// keysOnly.
func txnReadKeys(s *mvcc.Store, batch storage.Batch, rev int64, keys []string, keysOnly bool) ([]*service.KeyValue, error) {
	var opts []service.RangeOption
	if keysOnly {
		opts = append(opts, service.WithKeysOnly())
	}
	kvs := make([]*service.KeyValue, 0, len(keys))
	for _, key := range keys {
		got, _, _, err := s.RangeInBatchAt(batch, rev, []byte(key), nil, opts...)
		if err != nil {
			return nil, err
		}
		kvs = append(kvs, got...)
	}
	return kvs, nil
}

// txnReadRefusalResult is the non-fatal refusal of a transaction whose reply
// crossed service.MaxReplyBytes at read bytes.
func txnReadRefusalResult(read int64) sm.Result {
	return sm.Result{Data: protocol.EncodeTxnReadRefusal(service.MaxReplyBytes, read)}
}

// txnRead answers one read op of a transaction's executed branch at rev, the
// revision the branch's writes are staged at, through the batch, so the read
// sees every write staged before it in the same branch. An empty range end is
// a single-key get. Reserved and vector-namespace keys are never returned: the
// read's start key was refused before the branch ran, and a range spanning
// them answers as though they were absent.
func txnRead(s *mvcc.Store, batch storage.Batch, rev int64, op protocol.DecodedOp) (protocol.TxnReadResult, error) {
	if op.Flags&protocol.OpFlagReadOptions != 0 {
		return txnReadShaped(s, batch, rev, op)
	}
	var end []byte
	if len(op.RangeEnd) > 0 {
		end = op.RangeEnd
	}
	kvs, count, _, err := s.RangeInBatchAt(batch, rev, op.Key, end)
	if err != nil {
		return protocol.TxnReadResult{}, err
	}
	visible := kvs[:0]
	for _, e := range kvs {
		if statemachine.IsReservedKey(e.Key) || vector.IsForgedKey(e.Key) {
			count--
			continue
		}
		visible = append(visible, e)
	}
	return protocol.TxnReadResult{Kvs: visible, Count: count}, nil
}

// handleBatch processes a batch of operations. All operations are executed
// atomically at a single revision.
func (e *MVCCEngine) handleBatch(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	ops, flags, err := protocol.DecodeBatchFlags(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	return e.applyDecodedBatch(s, lr, batch, ops, flags)
}

// handleDeleteRange applies protocol.OpDeleteRange: it deletes every live key
// in [start, end) -- through the end of the keyspace when end is empty -- at
// ONE new revision, as a batch of OpMVCCDelete naming exactly those keys
// would. It goes through applyDecodedBatch rather than writing a storage
// range tombstone so a range delete keeps every guarantee a delete has: the
// reserved and vector namespaces refuse, secondary-index entries are removed,
// each key's history records the delete, and watchers see one delete event
// per key.
//
// The keys are read through batch, so a delete staged by an earlier entry of
// the same apply is not deleted again and a put staged by one is.
func (e *MVCCEngine) handleDeleteRange(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	start, end, err := statemachine.DecodeDeleteRange(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(start); refused {
		return res, nil, nil
	}
	iter := batch.NewIterator(&storage.IteratorOptions{
		LowerBound: mvcc.MetaLowerBound(),
		UpperBound: mvcc.MetaUpperBound(),
	})
	var keys [][]byte
	err = mvcc.ForEachMetaKeyInRange(iter, start, end, func(userKey []byte) bool {
		keys = append(keys, append([]byte(nil), userKey...))
		return true
	})
	_ = iter.Close()
	if err != nil {
		return sm.Result{}, nil, err
	}
	return e.applyDecodedBatch(s, lr, batch, deleteRangeOps(protocol.OpMVCCDelete, keys), 0)
}

// handleMovePrefix applies protocol.OpMVCCMovePrefix, the sqlite-vfs
// staged-commit publish (Q2 A, ruling 1115): at ONE new revision it puts the
// value of every live key under src at dst + (key without src), with no
// lease, deletes the src key, and applies the extra puts and single-key
// deletes after them (a later op on the same key wins, as in a batch). All
// source deletes are staged before the destination puts, and the unique
// pre-check is the ordered one (protocol.CmdFlagOrderedUnique), so a moved
// record under a unique index frees its value before its destination takes
// it and pre-validation agrees with execution order. The
// source keys are read through the batch at apply, as handleDeleteRange's
// are, so every replica moves the same set. A live count that differs from
// the expected count writes nothing and answers AppErrorConflict: the move
// names no keys, so the count is what makes a source key with no live value
// fail the whole publish. The compares are the publisher's read set, each
// evaluated through the batch before the source is read, as
// handleTransaction's are (reserved and forged vector compare keys
// refused first); the first that does not hold writes nothing and answers
// protocol.EncodeGuardRefusal naming its key, which a proposer tells apart
// from the count conflict. The reserved-key, vector-namespace, lease and
// unique-index refusals, history and one watch event per key hold as
// applyDecodedBatch's do for the same ops.
//
// The source is streamed, never loaded whole (#926 review round 42,
// finding 10): a validation pass walks it key by key and decides every
// refusal before anything is staged (scanMoveSource); the deletes are then
// staged one page of movePrefixPageKeys keys at a time, and each put takes
// its value from its source delete's watch event, so the apply path holds
// one page of the source beside the storage batch and the watch events
// every write already carries (movePeakBufferedBytes).
func (e *MVCCEngine) handleMovePrefix(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	src, dst, expected, extra, compares, err := protocol.DecodeMVCCMovePrefix(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(append([][]byte{src, dst}, statemachine.OpKeys(extra)...)...); refused {
		return res, nil, nil
	}
	// A compare is an existence oracle over the key it names, as in
	// handleTransaction: reserved and forged vector keys are refused
	// before any compare is evaluated.
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(compares)...); refused {
		return res, nil, nil
	}
	if verr := vector.RefuseForgedKeys(statemachine.CompareKeys(compares)...); verr != nil {
		return sm.Result{}, nil, verr
	}
	if bytes.HasPrefix(src, dst) || bytes.HasPrefix(dst, src) {
		return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid,
			"move prefix: source and destination prefixes overlap")}, nil, nil
	}
	// A source whose every byte is 0xff has no exclusive end key, and a nil
	// range end reads one key, not the prefix: such a move could pass the
	// count check while leaving descendant keys behind, so it is refused.
	srcEnd := storage.PrefixEnd(src)
	if srcEnd == nil {
		return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid,
			"move prefix: source prefix has no upper bound (every byte is 0xff)")}, nil, nil
	}
	for _, op := range extra {
		if (op.Type != protocol.OpMVCCPut && op.Type != protocol.OpMVCCDelete) || len(op.RangeEnd) > 0 {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid,
				"move prefix: an extra op must be a put or a single-key delete")}, nil, nil
		}
	}
	// The read set is checked before the source is read and before
	// anything is staged: the first compare that does not hold answers a
	// guard refusal naming its key and the move writes nothing. A read
	// error is returned, never treated as an absent key.
	for _, dc := range compares {
		cmp := decodedCompareToService(dc)
		kvResult, getErr := getInBatchAllowingAbsence(s, batch, cmp.Key)
		if getErr != nil {
			return sm.Result{}, nil, getErr
		}
		if !mvcc.Evaluate(&cmp, kvResult) {
			return sm.Result{Data: protocol.EncodeGuardRefusal(dc.Key)}, nil, nil
		}
	}
	e.movePeakBufferedBytes = 0
	scan, err := e.scanMoveSource(s, batch, src, dst, srcEnd, extra)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if res, refused, err := e.moveRefusal(s, lr, batch, scan, expected, extra); err != nil || refused {
		return res, nil, err
	}
	return e.stageMove(s, lr, batch, src, dst, srcEnd, scan.count, extra)
}

// movePrefixPageKeys bounds the source keys a prefix move stages at once
// (handleMovePrefix). A var so a test can shrink it.
var movePrefixPageKeys = 256

// moveScan is what the validation pass of a prefix move learns from its
// source without holding it.
type moveScan struct {
	// count is the live, non-reserved keys under the source.
	count int64
	// tooLong is the length of the first destination key over the client
	// key limit, or 0 when none is.
	tooLong int
	// reserved and forged are the first destination keys the reserved
	// namespace and the vector namespace refuse, or nil.
	reserved, forged []byte
	// deletes and puts are the source deletes and destination puts the
	// ordered unique pre-check must replay. A write is left out only when it
	// can neither release nor claim a unique entry (moveWriteMatters), which
	// leaves the pre-check's answer unchanged.
	deletes, puts []indexedWrite
	// retained is the bytes deletes and puts hold.
	retained int64
}

// noteMoveBuffered records n source bytes held at once by the running move.
func (e *MVCCEngine) noteMoveBuffered(n int64) {
	if n > e.movePeakBufferedBytes {
		e.movePeakBufferedBytes = n
	}
}

// movedKey is key's destination: dst + (key without src).
func movedKey(src, dst, key []byte) []byte {
	moved := make([]byte, 0, len(dst)+len(key)-len(src))
	return append(append(moved, dst...), key[len(src):]...)
}

// metaIterator opens an iterator over the live-key metadata namespace of r.
func metaIterator(r storage.Reader) storage.Iterator {
	return r.NewIterator(&storage.IteratorOptions{LowerBound: mvcc.MetaLowerBound(), UpperBound: mvcc.MetaUpperBound()})
}

// movableKey reports whether a live key under a move's source moves: the
// reserved and vector namespaces never do.
func movableKey(key []byte) bool {
	return !statemachine.IsReservedKey(key) && !vector.IsForgedKey(key)
}

// uniqueIndexCovers reports whether a unique index can hold an entry for
// key: one whose scope admits key and whose field is known, the indexes
// CheckUniqueViolationsBatch claims and releases entries in.
func (e *MVCCEngine) uniqueIndexCovers(key []byte) bool {
	for idxName, idx := range e.indexes {
		u, ok := idx.(uniqueIndexChecker)
		if !ok || !u.IsUnique() {
			continue
		}
		if _, ok := e.indexFields[idxName]; !ok {
			continue
		}
		if KeyInScope(e.indexScopes[idxName], key) {
			return true
		}
	}
	return false
}

// hasUniqueIndex reports whether any index is unique.
func (e *MVCCEngine) hasUniqueIndex() bool {
	for _, idx := range e.indexes {
		if u, ok := idx.(uniqueIndexChecker); ok && u.IsUnique() {
			return true
		}
	}
	return false
}

// moveWriteMatters reports whether a write of key, whose value before the
// write is before and after it is after (nil for a delete), can change the
// ordered unique pre-check: it releases an entry only when before parses
// as index fields, claims one only when after does, and both only in a
// unique index covering key; a key an extra op writes again is kept so
// that op sees the move's write.
func (e *MVCCEngine) moveWriteMatters(key, before, after []byte, rewritten map[string]struct{}) bool {
	if _, again := rewritten[string(key)]; again {
		return true
	}
	if !e.uniqueIndexCovers(key) {
		return false
	}
	return parseIndexFields(before) != nil || parseIndexFields(after) != nil
}

// scanMoveSource is a prefix move's validation pass: it walks the live keys
// under src in the order the move stages them, one key at a time, and
// records what the refusals need (moveScan). It reads a source value, and a
// destination's prior value, only when a unique index exists.
func (e *MVCCEngine) scanMoveSource(s *mvcc.Store, batch storage.Batch, src, dst, srcEnd []byte, extra []protocol.DecodedOp) (*moveScan, error) {
	scan := &moveScan{}
	unique := e.hasUniqueIndex()
	rewritten := make(map[string]struct{}, len(extra))
	for _, op := range extra {
		rewritten[string(op.Key)] = struct{}{}
	}
	iter := metaIterator(batch)
	defer func() { _ = iter.Close() }()
	var readErr error
	scanErr := mvcc.ForEachMetaKeyInRange(iter, src, srcEnd, func(key []byte) bool {
		if !movableKey(key) {
			return true
		}
		scan.count++
		moved := movedKey(src, dst, key)
		if scan.tooLong == 0 && len(moved) > protocol.MaxClientKeyLength {
			scan.tooLong = len(moved)
		}
		if scan.reserved == nil && statemachine.IsReservedKey(moved) {
			scan.reserved = moved
		}
		if scan.forged == nil && vector.IsForgedKey(moved) {
			scan.forged = moved
		}
		held := int64(len(key) + len(moved))
		if unique {
			var err error
			held, err = e.scanMoveUnique(s, batch, key, moved, rewritten, scan)
			if err != nil {
				readErr = err
				return false
			}
		}
		e.noteMoveBuffered(held + scan.retained)
		return true
	})
	if scanErr != nil {
		return nil, &mvcc.StoreError{Op: "move prefix scan", Err: scanErr}
	}
	if readErr != nil {
		return nil, readErr
	}
	return scan, nil
}

// scanMoveUnique reads the source value of key and the prior value of its
// destination moved, keeps the writes of the pair the unique pre-check must
// replay (moveWriteMatters), and returns the bytes it read.
func (e *MVCCEngine) scanMoveUnique(s *mvcc.Store, batch storage.Batch, key, moved []byte, rewritten map[string]struct{}, scan *moveScan) (int64, error) {
	kv, err := getInBatchAllowingAbsence(s, batch, key)
	if err != nil {
		return 0, err
	}
	var value []byte
	if kv != nil {
		value = kv.Value
	}
	var prior []byte
	if e.uniqueIndexCovers(moved) {
		pkv, err := getInBatchAllowingAbsence(s, batch, moved)
		if err != nil {
			return 0, err
		}
		if pkv != nil {
			prior = pkv.Value
		}
	}
	if e.moveWriteMatters(key, value, nil, rewritten) {
		k := append([]byte(nil), key...)
		scan.deletes = append(scan.deletes, indexedWrite{Key: k, Delete: true})
		scan.retained += int64(len(k))
	}
	if e.moveWriteMatters(moved, prior, value, rewritten) {
		scan.puts = append(scan.puts, indexedWrite{Key: moved, Value: value})
		scan.retained += int64(len(moved) + len(value))
	}
	return int64(len(key) + len(moved) + len(value) + len(prior)), nil
}

// moveRefusal answers the refusal a prefix move's validation pass found, in
// the order applyDecodedBatch would judge the move's ops (source deletes,
// destination puts, extra ops), or refused false when the move may stage.
func (e *MVCCEngine) moveRefusal(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, scan *moveScan, expected int64, extra []protocol.DecodedOp) (sm.Result, bool, error) {
	if scan.count != expected {
		return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict,
			fmt.Sprintf("move prefix: %d live keys under the source, expected %d", scan.count, expected))}, true, nil
	}
	// A destination key longer than the client key limit could never be
	// written by a client: the whole move is refused before anything is
	// staged, so neither the source nor the destination changes.
	if scan.tooLong > 0 {
		return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid,
			fmt.Sprintf("move prefix: destination key of %d bytes exceeds the %d-byte key limit",
				scan.tooLong, protocol.MaxClientKeyLength))}, true, nil
	}
	if scan.reserved != nil {
		res, _ := statemachine.ReservedKeyRefusal(scan.reserved)
		return res, true, nil
	}
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.OpKeys(extra)...); refused {
		return res, true, nil
	}
	if verr := validateDecodedOps(extra); verr != nil {
		return sm.Result{}, true, verr
	}
	if scan.forged != nil {
		return sm.Result{}, true, vector.RefuseForgedKeys(scan.forged)
	}
	if verr := vector.RefuseForgedKeys(statemachine.OpKeys(extra)...); verr != nil {
		return sm.Result{}, true, verr
	}
	// The moved puts carry no lease: only an extra op can name one.
	if res, refused := statemachine.OpsLeaseRefusal(lr, extra); refused {
		return res, true, nil
	}
	writes := make([]indexedWrite, 0, len(scan.deletes)+len(scan.puts)+len(extra))
	writes = append(append(append(writes, scan.deletes...), scan.puts...), writesFromOps(extra)...)
	if verr := CheckUniqueViolationsBatch(batch, e.indexes, e.indexFields, e.indexScopes, writes, mvccPriorValueReader(s, batch)); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, true, err
		}
		return sm.Result{}, true, verr
	}
	return sm.Result{}, false, nil
}

// moveSourcePage returns up to limit live, movable keys under src in the
// order the move stages them, and the bytes they hold. A move deletes each
// page before it reads the next, so every page starts at src again.
func moveSourcePage(batch storage.Batch, src, srcEnd []byte, limit int) ([][]byte, int64, error) {
	iter := metaIterator(batch)
	defer func() { _ = iter.Close() }()
	keys := make([][]byte, 0, limit)
	var held int64
	err := mvcc.ForEachMetaKeyInRange(iter, src, srcEnd, func(key []byte) bool {
		if !movableKey(key) {
			return true
		}
		keys = append(keys, append([]byte(nil), key...))
		held += int64(len(key))
		return len(keys) < limit
	})
	if err != nil {
		return nil, 0, &mvcc.StoreError{Op: "move prefix page", Err: err}
	}
	return keys, held, nil
}

// MoveSourceChangedError reports a prefix move whose staging pass found a
// source other than the one its validation pass judged in the same apply:
// a storage fault, never a client error, so the apply fails.
type MoveSourceChangedError struct {
	// Key is the source key without a value, or nil for a count change.
	Key []byte
	// Validated and Staged are the key counts of the two passes.
	Validated, Staged int64
}

func (e *MoveSourceChangedError) Error() string {
	if e.Key != nil {
		return fmt.Sprintf("move prefix: source key %q has no value to move", e.Key)
	}
	return fmt.Sprintf("move prefix: validated %d source keys, staged %d", e.Validated, e.Staged)
}

// stageMove stages a validated prefix move at one new revision: every
// source delete, page by page, then every destination put, each taking its
// value from its source delete's event, then the extra ops.
func (e *MVCCEngine) stageMove(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, src, dst, srcEnd []byte, count int64, extra []protocol.DecodedOp) (sm.Result, []Notification, error) {
	const flags = protocol.CmdFlagOrderedUnique
	rev := s.CurrentRevision() + 1
	var notifs []Notification
	var staged int64
	for {
		keys, held, err := moveSourcePage(batch, src, srcEnd, movePrefixPageKeys)
		if err != nil {
			return sm.Result{}, nil, err
		}
		e.noteMoveBuffered(held)
		for _, key := range keys {
			n, opErr := e.executeDecodedOpWithNotify(s, lr, batch, protocol.DecodedOp{Type: protocol.OpMVCCDelete, Key: key}, rev, flags)
			if opErr != nil {
				return sm.Result{}, nil, opErr
			}
			notifs = append(notifs, n...)
		}
		staged += int64(len(keys))
		if len(keys) < movePrefixPageKeys {
			break
		}
	}
	if staged != count {
		return sm.Result{}, nil, &MoveSourceChangedError{Validated: count, Staged: staged}
	}
	deletes := notifs[:len(notifs):len(notifs)]
	for _, del := range deletes {
		if del.PrevKV == nil {
			return sm.Result{}, nil, &MoveSourceChangedError{Key: del.Key}
		}
		put := protocol.DecodedOp{Type: protocol.OpMVCCPut, Key: movedKey(src, dst, del.Key), Value: del.PrevKV.Value}
		n, opErr := e.executeDecodedOpWithNotify(s, lr, batch, put, rev, flags)
		if opErr != nil {
			return sm.Result{}, nil, opErr
		}
		notifs = append(notifs, n...)
	}
	for _, op := range extra {
		n, opErr := e.executeDecodedOpWithNotify(s, lr, batch, op, rev, flags)
		if opErr != nil {
			return sm.Result{}, nil, opErr
		}
		notifs = append(notifs, n...)
	}
	if staged > 0 || len(extra) > 0 {
		s.SetRevision(rev)
	}
	return sm.Result{Value: uint64(rev)}, notifs, nil
}

// applyDecodedBatch applies a decoded operation set atomically at one new
// revision. Every refusal is asked before anything is staged, so a refused
// set leaves the batch untouched. It is the single body behind OpBatch,
// OpDeleteRange and OpMVCCMovePrefix.
func (e *MVCCEngine) applyDecodedBatch(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, ops []protocol.DecodedOp, flags byte) (sm.Result, []Notification, error) {
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.OpKeys(ops)...); refused {
		return res, nil, nil
	}

	// Pre-validate the OPCODES first: an operation this engine cannot execute
	// refuses the whole batch and stages nothing (validateDecodedOps).
	if verr := validateDecodedOps(ops); verr != nil {
		return sm.Result{}, nil, verr
	}
	// No operation in the batch may touch the reserved vector namespace,
	// checked before anything in it is staged (go-qrdb vector-replicated
	// review, B3).
	if verr := vector.RefuseForgedKeys(statemachine.OpKeys(ops)...); verr != nil {
		return sm.Result{}, nil, verr
	}
	if res, refused := statemachine.OpsLeaseRefusal(lr, ops); refused {
		return res, nil, nil
	}

	// Pre-validate unique-index constraints for the whole batch (read-only,
	// delete-aware) so a violation rejects the batch atomically via a non-fatal
	// application error rather than stalling consensus mid-apply.
	if verr := checkUniqueForOps(batch, e.indexes, e.indexFields, e.indexScopes, ops, flags, mvccPriorValueReader(s, batch)); verr != nil {
		if res, handled, err := asAppErrResult(verr); handled {
			return res, nil, err
		}
		return sm.Result{}, nil, verr
	}

	rev := s.CurrentRevision() + 1
	var notifs []Notification
	for _, op := range ops {
		opNotifs, opErr := e.executeDecodedOpWithNotify(s, lr, batch, op, rev, flags)
		if opErr != nil {
			return sm.Result{}, nil, opErr
		}
		notifs = append(notifs, opNotifs...)
	}
	if len(ops) > 0 {
		s.SetRevision(rev)
	}

	return sm.Result{Value: uint64(rev)}, notifs, nil
}

// decodedCompareToService converts a protocol.DecodedCompare to a
// service.Compare.
func decodedCompareToService(dc protocol.DecodedCompare) service.Compare {
	return service.Compare{
		Key:            dc.Key,
		Target:         service.CompareTarget(dc.Target),
		Result:         service.CompareResult(dc.Result),
		Version:        dc.Version,
		CreateRevision: dc.CreateRevision,
		ModRevision:    dc.ModRevision,
		Value:          dc.Value,
		Lease:          dc.Lease,
		RangeEnd:       dc.RangeEnd,
	}
}

// executeDecodedOpWithNotify executes a single decoded operation (Put or
// Delete) within a batch at the given revision and returns watch
// notifications. Used by both transaction and batch handlers. Secondary
// indexes are updated for put and delete operations; flags are the command's
// protocol.CmdFlag* bits (see updateIndexesBatch for CmdFlagOrderedUnique).
func (e *MVCCEngine) executeDecodedOpWithNotify(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, op protocol.DecodedOp, rev int64, flags byte) ([]Notification, error) {
	switch op.Type {
	case protocol.OpMVCCPut:
		prevKv, err := getInBatchAllowingAbsence(s, batch, op.Key)
		if err != nil {
			return nil, err
		}
		// Validate index constraints before writing to the batch so that a
		// unique violation aborts the operation without leaving partial state.
		// Only a command proposed with ordered-unique-check releases the
		// previous value's entries on a non-JSON overwrite; an unflagged one
		// replays as the binary that committed it applied it.
		ordered := flags&protocol.CmdFlagOrderedUnique != 0
		if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, op.Key, op.Value, prevKv, ordered); err != nil {
			return nil, err
		}
		kvResult, err := s.PutInBatch(batch, op.Key, op.Value, op.LeaseID, rev)
		if err != nil {
			return nil, err
		}
		if err := bindLease(lr, batch, op.Key, op.LeaseID); err != nil {
			return nil, err
		}
		return []Notification{{
			EventType: service.EventPut,
			Key:       op.Key,
			KV:        kvResult,
			PrevKV:    prevKv,
		}}, nil

	case protocol.OpMVCCDelete:
		prevKv, err := s.DeleteInBatch(batch, op.Key, rev)
		if err != nil {
			return nil, err
		}
		if err := bindLease(lr, batch, op.Key, lease.NoLease); err != nil {
			return nil, err
		}
		if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, op.Key, prevKv); err != nil {
			return nil, err
		}
		deleteKv := &service.KeyValue{
			Key:         op.Key,
			ModRevision: rev,
		}
		return []Notification{{
			EventType: service.EventDelete,
			Key:       op.Key,
			KV:        deleteKv,
			PrevKV:    prevKv,
		}}, nil

	default:
		return nil, &protocol.UnknownOpError{Op: op.Type}
	}
}

// ---------------------------------------------------------------------------
// Lease handlers
// ---------------------------------------------------------------------------

// bindLease records, in the apply batch and the lessor, that key's newly
// written value names leaseID (lease.NoLease for none, which is also what a
// delete records). Every write path calls it, so a key always belongs to the
// lease of its latest value and to no other.
//
// With no lessor there is nothing to bind: a write naming a lease was already
// refused by statemachine.LeaseRefusal before it staged anything.
func bindLease(lr *lease.Lessor, batch storage.Batch, key []byte, leaseID int64) error {
	if lr == nil {
		return nil
	}
	return lr.Bind(batch, key, leaseID)
}

// handleLeaseGrant creates a new lease with the specified TTL.
func handleLeaseGrant(_ *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	ttl, err := protocol.DecodeLeaseGrant(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if lr == nil {
		// Lease subsystem not configured on this SM: surface as a non-fatal
		// application error so the apply loop keeps advancing.
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	info, err := lr.Grant(batch, ttl)
	if err != nil {
		// A lease-table write fault is local to this replica and must halt
		// apply, never be answered as a refusal its peers did not make.
		var twe *lease.TableWriteError
		if errors.As(err, &twe) {
			return sm.Result{}, nil, err
		}
		// Invalid TTL (and similar input-shaped grant failures) are
		// deterministic application errors, not corruption: surface via the
		// result payload rather than stalling consensus.
		return statemachine.RefusalResult(err), nil, nil
	}

	return sm.Result{Value: uint64(info.ID)}, nil, nil
}

// noteDirectIndexRemovals records every index whose scope holds key in
// directIndexRemovals, before a lease revoke removes the key's entries from
// committed storage directly. Only the apply goroutine reads or writes it.
func (e *MVCCEngine) noteDirectIndexRemovals(key []byte) {
	for name := range e.indexes {
		if !KeyInScope(e.indexScopes[name], key) {
			continue
		}
		if e.directIndexRemovals == nil {
			e.directIndexRemovals = make(map[string]struct{})
		}
		e.directIndexRemovals[name] = struct{}{}
	}
}

// handleLeaseRevoke expires a lease and deletes the keys still bound to it at
// a new revision, retracting their secondary-index entries as an ordinary
// delete does. A key re-put under another lease or with none since it was
// bound here has already left the lease (lease.Lessor.Bind) and is untouched.
// If the lease does not exist the operation is a no-op; Raft state machine
// handlers must be idempotent so cleanup proposals (e.g. deferred test
// teardown or duplicate revoke) do not produce a fatal Apply error that would
// stall consensus.
func (e *MVCCEngine) handleLeaseRevoke(s *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	leaseID, err := protocol.DecodeLeaseRevoke(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if lr == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	keys, err := lr.Revoke(batch, leaseID)
	if err != nil {
		var nfe *lease.NotFoundError
		if errors.As(err, &nfe) {
			// Lease already gone — idempotent success.
			return sm.Result{Value: 0}, nil, nil
		}
		return sm.Result{}, nil, err
	}

	var notifs []Notification
	if len(keys) > 0 {
		rev := s.CurrentRevision() + 1
		for _, key := range keys {
			// An import-staging key (pkg/importstage) was never written
			// through s *mvcc.Store -- see handleImportStage -- so deleting
			// it through the store would silently no-op (its Encode*Key
			// never matches the raw key) and leak the staged bytes forever.
			// Delete it the same raw way it was written.
			if importstage.IsTableKey(key) {
				if delErr := batch.Delete(key); delErr != nil {
					return sm.Result{}, nil, delErr
				}
				continue
			}
			prevKv, delErr := s.DeleteInBatch(batch, key, rev)
			if delErr != nil {
				// DeleteInBatch fails only on a storage fault reading the previous
				// value or writing the tombstone (an absent key tombstones without
				// error). That is an apply fault, as on
				// the Pebble state machine: the lessor has already dropped the
				// lease, so carrying on would leave the key with nothing to
				// expire it, on this replica alone.
				return sm.Result{}, nil, delErr
			}
			// The index entries are removed from committed storage directly,
			// as every member of the merge base removes them: staging them in
			// the batch would change what a revoke applied in one Update with
			// a leased put leaves, a replicated change no cluster feature gates
			// (#2625, Codex P0 mvcc_engine.go:3551). A batch that then fails
			// to commit keeps the record without its entries, so the indexes
			// the removal may reach are noted (directIndexRemovals) and
			// resyncIndexes refuses their pages (#2625, Codex P1
			// mvcc_engine.go:978).
			// An index a strict unique create built stages its removal in the
			// batch instead (removeRevokedIndexes): noting it as well only
			// refuses its pages after a failed commit, which fails closed.
			e.noteDirectIndexRemovals(key)
			if ierr := e.removeRevokedIndexes(batch, key, prevKv); ierr != nil {
				return sm.Result{}, nil, ierr
			}
			deleteKv := &service.KeyValue{
				Key:         key,
				ModRevision: rev,
			}
			notifs = append(notifs, Notification{
				EventType: service.EventDelete,
				Key:       key,
				KV:        deleteKv,
				PrevKV:    prevKv,
			})
		}
		if len(notifs) > 0 {
			s.SetRevision(rev)
		}
	}

	return sm.Result{Value: uint64(len(keys))}, notifs, nil
}

// removeRevokedIndexes retracts the secondary-index entries of a key a lease
// revoke deleted. An index a strict unique create built (indexUniqueStrict)
// retracts them through the apply batch, as every other delete of the
// engine does: an entry an earlier command of the same Update staged -- the
// leased put's own, or one the create's backfill wrote through the batch --
// is only in the batch, where a delete against committed storage cannot
// reach it, so it would commit for the deleted record. Through the batch the
// revoke removes the committed entry and the staged one alike, so such an
// index ends the same however the commands are grouped into Updates. The
// strict create that marks the index is a logged command proposed only once
// every member applies it (featuregate.IndexUniqueStrict), and its catalog
// record carries the mark across a restore, so every member retracts the
// same entries for it.
//
// Every other index -- and one that cannot stage a delete
// (index.BatchableIndex) -- is retracted from committed storage, exactly as
// the release before the strict create does: a member running that release,
// and a replay of a historical log, commit the same index state for it, a
// staged entry of the same Update included.
func (e *MVCCEngine) removeRevokedIndexes(batch storage.Batch, key []byte, prevKv *service.KeyValue) error {
	if len(e.indexUniqueStrict) == 0 {
		return RemoveIndexes(e.indexes, e.indexFields, e.indexScopes, key, prevKv)
	}
	staged := make(map[string]index.Index, len(e.indexUniqueStrict))
	direct := make(map[string]index.Index, len(e.indexes))
	for name, idx := range e.indexes {
		if _, ok := idx.(index.BatchableIndex); ok && e.indexUniqueStrict[name] {
			staged[name] = idx
		} else {
			direct[name] = idx
		}
	}
	if err := RemoveIndexesBatch(batch, staged, e.indexFields, e.indexScopes, key, prevKv); err != nil {
		return err
	}
	return RemoveIndexes(direct, e.indexFields, e.indexScopes, key, prevKv)
}

// handleLeaseKeepAlive resets a lease's TTL.
func handleLeaseKeepAlive(_ *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	leaseID, err := protocol.DecodeLeaseKeepAlive(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if lr == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	// The batch receives the deletion of the lease's checkpoint record, if it
	// has one (lease.Lessor.KeepAlive).
	l, err := lr.KeepAlive(batch, leaseID)
	if err != nil {
		var nfe *lease.NotFoundError
		if errors.As(err, &nfe) {
			// Lease already gone — idempotent success.
			return sm.Result{Value: 0, Data: protocol.EncodeLeaseKeepAliveNotFound(leaseID)}, nil, nil
		}
		return sm.Result{}, nil, err
	}

	// The apply already computed the lease's post-reset state; carrying it
	// back in Data lets the service layer answer the caller from this
	// committed result instead of a second, separately linearized read
	// (go-qrdb#275).
	return sm.Result{Value: uint64(leaseID), Data: protocol.EncodeLeaseInfo(l.ID, l.GrantedTTL, l.RemainingTTL, l.Keys)}, nil, nil
}

// handleLeaseCheckpoint records the leader's checkpoint of the remaining TTL of
// a batch of leases (lease.Lessor.ApplyCheckpoints), so that a replica that
// becomes leader counts each lease from what it had left. A storage fault is
// an apply fault, as for every lease-table write.
func handleLeaseCheckpoint(_ *mvcc.Store, lr *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	token, index, cps, err := protocol.DecodeLeaseCheckpoint(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if lr == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "lease"}), nil, nil
	}

	if err := lr.ApplyCheckpoints(batch, token, index, cps); err != nil {
		return sm.Result{}, nil, err
	}
	return sm.Result{Value: uint64(len(cps))}, nil, nil
}

// ---------------------------------------------------------------------------
// Replicated audit chain handler
// ---------------------------------------------------------------------------

// handleAuditAppend applies one protocol.OpAuditAppend command: either
// sub-type, append or prune, against the engine's attached audit.Chain. The
// sequence number and hash digest for an append are assigned by
// Chain.Append itself, never read from the payload, which is what makes
// every replica compute the identical chain from the identical committed
// entry.
func (e *MVCCEngine) handleAuditAppend(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	subtype, tenantID, body, err := protocol.DecodeAuditCommand(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if e.auditChain == nil {
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "audit"}), nil, nil
	}

	switch subtype {
	case protocol.AuditSubtypeAppend:
		var ev audit.AuditEvent
		if unmarshalErr := json.Unmarshal(body, &ev); unmarshalErr != nil {
			// The outer command (subtype, tenant id, body length) decoded
			// fine -- this is a well-formed body that merely fails to
			// unmarshal as an AuditEvent, a deterministic consequence of
			// the committed entry's own bytes that every replica reaches
			// identically, so it is a refusal, not a halt. Contrast the
			// unknown-subtype and truncated-framing cases below and in
			// DecodeAuditCommand, which stay halts: those name a shape this
			// binary does not recognize at all, the same class as
			// protocol.UnknownOpError.
			return statemachine.RefusalResult(&protocol.InvalidCommandError{Reason: "audit append: malformed event: " + unmarshalErr.Error()}), nil, nil
		}
		seq, appendErr := e.auditChain.Append(batch, tenantID, ev)
		if appendErr != nil {
			// A table-write fault is local to this replica and must halt
			// apply, never be answered as a refusal its peers did not make --
			// exactly the lease-table TableWriteError rule. Everything else
			// Append can return (a missing Timestamp, an event that will not
			// re-marshal) is a deterministic consequence of the bytes in the
			// committed entry: every replica reaches the identical refusal
			// from the identical input, so it is encoded as an application
			// result rather than returned as a Go error that would stall
			// Raft on a command every replica is equally unable to apply.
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
		deleted, pruneErr := e.auditChain.Prune(batch, tenantID, cutoff)
		if pruneErr != nil {
			return sm.Result{}, nil, pruneErr
		}
		return sm.Result{Value: uint64(deleted)}, nil, nil

	default:
		return sm.Result{}, nil, &protocol.InvalidCommandError{Reason: "audit command: unknown sub-type"}
	}
}

// handleVerifiableLog applies one OpVerifiableLog command to the engine's log
// registry. Classification -- refusal versus halt -- is
// statemachine.ApplyVerifiableLog's, shared with the pebble state machine.
func (e *MVCCEngine) handleVerifiableLog(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	res, err := statemachine.ApplyVerifiableLog(e.logs, e.applyReader(), batch, payload)
	return res, nil, err
}

// ---------------------------------------------------------------------------
// Index handlers
// ---------------------------------------------------------------------------

// handleIndexCreate creates a new secondary index, storage-backed via
// index.NewStoragePebbleIndex so it works identically over every
// storage.Storage implementation. After creation, existing data is
// backfilled into the index.
func (e *MVCCEngine) handleIndexCreate(store *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	// A value-ordered create writes entries a fresh engine can read only
	// through the definition the index catalog records, so the key-order flag
	// takes effect only on a create that also records it (opts.Catalog): the
	// definition and the rebuilt entries then commit together, in the apply
	// batch. Without the catalog flag the create builds at the raw encoding,
	// as one before the key-order flag did (go-qrdb#2601).
	if opts.KeyOrder && !opts.Catalog {
		opts.KeyOrder = false
	}
	// record is the catalog record of the definition this create applies:
	// the payload itself, unless the definition applied differs from the
	// command (an encoding-only rebuild keeps the existing definition, a
	// rebuild never moves an index off the ordered encoding).
	record := payload
	redefined := false

	valueType := IndexCreateValueType(opts)
	// The key prefix every key this index may hold must carry: the namespace
	// read back off the name plus the prefix the creator declared. It bounds
	// both the backfill below and every subsequent maintenance call
	// (go-qrdb#410).
	scope := ComposeIndexScope(name, opts.KeyPrefix)

	e.indexMu.Lock()
	existing, exists := e.indexes[name]
	// A create carrying KeyOrderRecord applies the revised rules below; a
	// create without it applies the rules every member applied before the
	// flag, whatever index it applies over, so a member that predates the
	// flag reaches the same state. The catalog record carries the flag, so
	// an engine that restores the index knows the revised form built it.
	// The flag covers text indexes only: a numeric create carrying it
	// applies the rules a create without it applies.
	revised := opts.KeyOrderRecord && valueType != index.IndexValueTypeNumeric
	// The shard's index cap is checked here, against the index set the create
	// applies over, so it holds across replicas: a check in the service ahead
	// of the proposal let two nodes each admit the last slot.
	if index.CreateExceedsCap(exists, len(e.indexes), opts.MaxIndexes) {
		e.indexMu.Unlock()
		return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil, nil
	}
	// A new index whose entries would share a key range with one the shard
	// holds is refused before anything is written, for a command carrying
	// protocol.IndexCreateOptions.NameRanges (go-qrdb#2753).
	if !exists && opts.NameRanges {
		if other, collides := index.NameRangeCollision(name, e.indexes); collides {
			e.indexMu.Unlock()
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeConflictMessage(name, other))}, nil, nil
		}
	}
	if exists {
		owner := e.indexOwners[name]
		// A create naming an index ANOTHER owner holds is refused rather than
		// adopted (go-qrdb#426). It is an application error, not a Go error:
		// the outcome is a deterministic consequence of committed input, and
		// returning an error here would stall consensus.
		if index.CheckCreateOwner(name, owner, opts.Owner) != nil {
			e.indexMu.Unlock()
			return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, owner)}, nil, nil
		}
		// Index already present under the same owner, value type and key
		// scope — idempotent success so Raft Apply does not stall on
		// duplicate create proposals. Existence is otherwise keyed by name
		// only: a same-owner re-create diverging in field or uniqueness is a
		// no-op and the original definition wins. A key-scope difference
		// rebuilds the index only for a command carrying
		// protocol.IndexCreateOptions.Rescope, proposed once
		// featuregate.IndexRescope is enabled: one without it (an older
		// proposer, a historical log) keeps the existing index and its
		// original scope, as every replica of the merge base does.
		// A command asking for the ordered text encoding over an index stored
		// at an older one (indexdef.TextEncodingUpgrade) rebuilds the index
		// from its records, keeping its definition (indexdef.RebuildOptions).
		// Any other rebuild keeps an ordered index ordered
		// (indexdef.KeepTextEncoding).
		sameDefinition := e.indexValueTypes[name] == valueType && (!opts.Rescope || bytes.Equal(e.indexScopes[name], scope))
		// The first revised create over an index a create without the flag
		// built rebuilds it as an upgrade does, so the index is recorded and
		// marked; a revised create over a marked index of its definition and
		// encoding changes nothing.
		adopt := revised && hasDefinition(existing) && opts.KeyOrder && !opts.Numeric && !e.indexKeyOrderRecord[name]
		// The first strict create over a unique index no strict create built
		// (indexUniqueStrict) -- a revised create without UniqueStrict, or one
		// applied before go-qrdb#2677, whose backfill skipped any duplicate
		// it met -- does not report success over it: it rebuilds it as an
		// upgrade does, so the duplicate refusal below reads the records and
		// refuses on a duplicate, leaving the index as it was, and a rebuild
		// records the flag and marks the index. The uniqueness is the
		// retained definition's (indexdef.RebuildOptions), not the command's.
		tighten := revised && hasDefinition(existing) && opts.KeyOrder && !opts.Numeric && opts.UniqueStrict &&
			(opts.Rescope || opts.Catalog) && definitionUnique(definitionOf(existing)) && !e.indexUniqueStrict[name]
		if sameDefinition && !adopt && !tighten && !indexdef.TextEncodingUpgrade(existing, hasDefinition(existing), opts) {
			e.indexMu.Unlock()
			return sm.Result{Value: 1}, nil, nil
		}
		// What follows clears the entries under the name, and with them those
		// of any index sharing its key range: a command carrying
		// protocol.IndexCreateOptions.NameRangesRebuild is refused here
		// instead (go-qrdb#2825).
		if opts.NameRangesRebuild {
			if other, collides := index.NameRangeCollision(name, e.indexes); collides {
				e.indexMu.Unlock()
				return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeReplaceMessage(name, other))}, nil, nil
			}
		}
		if sameDefinition {
			fieldName = e.indexFields[name]
			opts = indexdef.RebuildOptions(definitionOf(existing), opts)
			redefined = true
		} else if kept := indexdef.KeepTextEncoding(existing, true, opts); kept.KeyOrder != opts.KeyOrder {
			// The rebuild keeps the ordered encoding. Under the revised rules
			// ordered entries are read back only through the definition the
			// catalog records, so the rebuilt definition is recorded with
			// them in the batch even when the command does not carry the
			// catalog flag; a create without the flag applies what every
			// member applied before it.
			opts = kept
			if revised {
				opts.Catalog = true
			}
			redefined = true
		}
		// A rebuild of an ordered text index the revised form built keeps
		// that form whatever the command carries: its definition is
		// recorded with the flag in the same batch as its entries, and its
		// record is never removed, so a fresh engine restores it marked. A
		// command without the catalog flag that predates the revised form
		// can commit after it, as a delayed rescope does; every member
		// applying it runs this rule, since the revised form is proposed
		// only once every member does (featuregate.IndexKeyOrderRecord).
		if !revised && e.indexKeyOrderRecord[name] && opts.KeyOrder && valueType != index.IndexValueTypeNumeric {
			opts.Catalog = true
			opts.KeyOrderRecord = true
			redefined = true
		}
		// A rebuild of a unique index a strict create built keeps it strict
		// the same way: a command without UniqueStrict -- a rescope proposed
		// before featuregate.IndexUniqueStrict was enabled -- can commit
		// after the strict create, and clearing the mark would send later
		// lease revokes back to committed storage. The mark is replicated
		// state, set only once every member applies the strict form, so
		// every member applies this rule alike.
		if e.indexUniqueStrict[name] && !opts.UniqueStrict && opts.Unique && opts.KeyOrder && valueType != index.IndexValueTypeNumeric {
			opts.Catalog = true
			opts.KeyOrderRecord = true
			opts.UniqueStrict = true
			redefined = true
		}
		// A different value type (see IndexCreateValueType) or key scope
		// rebuilds the index at the requested one: the old terms are cleared
		// and only the new scope is backfilled. The stale index leaves the
		// apply view now; readers keep it, over its committed terms, until the
		// batch carrying the rebuild commits, and it is closed then.
		if opts.Rescope && opts.Unique && !bytes.Equal(e.indexScopes[name], scope) {
			check := NewUniqueScopeCheck(fieldName, scope, UniqueCheckConfig(indexConfigFor(name, opts), valueType, opts))
			start, end := backfillRange(scope)
			conflict, err := check.ScanConflict(func() ([]*service.KeyValue, error) {
				kvs, _, _, err := store.RangeInBatch(batch, start, end)
				return kvs, err
			})
			if err != nil {
				e.indexMu.Unlock()
				return sm.Result{}, nil, err
			}
			if conflict {
				e.indexMu.Unlock()
				return RescopeConflictResult(name), nil, nil
			}
		}
		if refusal, refused, err := revisedUniqueDuplicates(store, batch, name, fieldName, valueType, opts); err != nil || refused {
			e.indexMu.Unlock()
			return refusal, nil, err
		}
		e.unpublishIndex(name, existing)
	} else if refusal, refused, err := revisedUniqueDuplicates(store, batch, name, fieldName, valueType, opts); err != nil || refused {
		e.indexMu.Unlock()
		return refusal, nil, err
	}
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
	if redefined || strictDropped {
		rebuilt, err := indexdef.Record(name, fieldName, opts)
		if err != nil {
			e.indexMu.Unlock()
			return sm.Result{}, nil, err
		}
		record = rebuilt
	}

	idx, scope, idxErr := e.openIndex(name, opts)
	if idxErr != nil {
		e.indexMu.Unlock()
		return sm.Result{}, nil, idxErr
	}

	e.indexMu.Unlock()

	// Backfill BEFORE publishing the index into e.indexes/e.indexFields, so a
	// concurrent Lookup (which only takes indexMu.RLock() to fetch the *index.Index
	// reference, then reads it unlocked) can never observe a partially-populated
	// index. Update() entries are applied strictly sequentially by the single
	// Raft apply goroutine, so no concurrent write can race this handler for the
	// same index name; only concurrent reads via Lookup are possible, and those
	// are safe once the index is only made visible in its fully-backfilled state.
	// The backfill scan reads through the apply batch so the index includes the
	// keys written by earlier entries of the same batch. Scanning committed
	// storage would make the index's contents depend on how the apply loop
	// happened to group the log.
	//
	// The scan is bounded by the scope rather than filtered after the fact, so
	// creating an index on one database does not read every other database's
	// keys on the way past.
	//
	// Entries already stored under the name are cleared first, then the scope
	// is backfilled. A command carrying Rescope clears and backfills through
	// the apply batch, dropping index entries earlier entries of the batch
	// staged; a command without it clears committed storage and backfills
	// directly, as every replica of the merge base does.
	start, end := backfillRange(scope)
	if revisedStrictBackfill(opts, valueType) {
		// A strict unique rebuild reads the whole keyspace its scope
		// allows, keys that begin with 0xFF included (strictBackfillRange).
		start, end = strictBackfillRange(scope, opts.UniqueStrict)
	}
	scan := func() ([]*service.KeyValue, error) {
		kvs, _, _, err := store.RangeInBatch(batch, start, end)
		return kvs, err
	}
	//
	// A create proposed under the index-catalog feature (opts.Catalog) also
	// clears and backfills in the batch: a member that predates the feature
	// clears the committed entries and writes the backfill outside it, and a
	// put earlier in the same batch would leave the two with different
	// entries. Without either flag, every member does what the old one does.
	//
	// A value-ordered text create of the revised form -- a first create, the
	// rebuild that adopts an index built without the flag, or a rebuild that
	// keeps the revised form -- backfills through backfillIndexInBatchStrict:
	// a scan or insert failure is returned, so the batch does not commit and
	// the Update fails rather than committing an incomplete index with its
	// catalog record. Every other create backfills as before the flag.
	//
	// The backfill other than the strict one logs and skips a scan or entry
	// it cannot write; complete reports whether it wrote them all, and an
	// incomplete one leaves the index marked (clearedByDrop) when it is
	// published, so its pages are refused until a create rebuilds it whole
	// (#2625, Codex P1 kv_engine.go:1247).
	complete := true
	if opts.Rescope || opts.Catalog {
		if err := idx.ClearBatch(batch); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
		if revisedStrictBackfill(opts, valueType) {
			if err := backfillIndexInBatchStrict(batch, scan, idx, fieldName, scope, opts.UniqueStrict); err != nil {
				_ = idx.Close()
				return sm.Result{}, nil, err
			}
		} else {
			complete = backfillIndexInBatchComplete(batch, scan, idx, fieldName, scope)
		}
	} else {
		// The clear and the backfill below write committed storage directly,
		// outside the batch whose commit (commitBatch) publishes the index
		// under e.pageMu, and the clear takes the entries every index
		// sharing the name's key range holds in it: no page of such an index
		// may read that range part cleared or part rebuilt and report it
		// whole. Each is marked cleared (clearedByDrop) before the writes,
		// under e.pageMu, so no page is between its check and its snapshot
		// then, and a page refuses it from then on until a create rebuilds
		// it; the name itself is withdrawn from readers (#2625, Codex P1
		// mvcc_engine.go:3829).
		e.pageMu.Lock()
		e.indexMu.Lock()
		if exists {
			e.withdrawReaderIndex(name)
			// The index the create replaces loses its entries too: a batch
			// that fails to commit restores its definition (resyncIndexes)
			// over the cleared range, and the mark moves to the restored
			// instance, so its pages stay refused until a create rebuilds
			// it; one that commits replaces it, and the mark goes (#2625,
			// Codex P1 mvcc_engine.go:3950).
			if e.clearedByDrop == nil {
				e.clearedByDrop = make(map[string]clearedIndex)
			}
			e.clearedByDrop[name] = clearedIndex{idx: e.indexes[name], created: name, why: selfClearedCreate}
		}
		e.markClearedByCreate(name)
		e.indexMu.Unlock()
		e.pageMu.Unlock()
		if err := idx.Clear(); err != nil {
			return sm.Result{}, nil, err
		}
		complete = backfillIndexComplete(scan, idx, fieldName, scope)
		if directCreateHook != nil {
			directCreateHook(e, name)
		}
	}

	// The definition is recorded in the index catalog, in the same batch as
	// the entries the backfill wrote, so a fresh engine over this storage
	// -- a reopened standalone store or a snapshot recovery, neither of which
	// replays the create -- restores the index (see restoreIndexes). The
	// record is the create payload itself, so the restored definition is the
	// one applied here.
	//
	// Only a create proposed under the index-catalog feature
	// (opts.Catalog) writes the record: the record is in replica hashes and
	// snapshots, so writing it for a create a member that predates the
	// catalog also applies would diverge the group. A create without it
	// still clears a record an earlier create under the name left, so a
	// fresh engine never restores a definition the log has since replaced.
	if opts.Catalog {
		if err := batch.Set(index.CatalogKey(name), record); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
	} else if exists {
		if err := batch.Delete(index.CatalogKey(name)); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
	}

	e.indexMu.Lock()
	e.publishIndex(name, fieldName, idx, scope, opts)
	if !complete {
		if e.clearedByDrop == nil {
			e.clearedByDrop = make(map[string]clearedIndex)
		}
		e.clearedByDrop[name] = clearedIndex{idx: idx, created: name, why: incompleteBackfill}
	}
	e.indexMu.Unlock()

	return sm.Result{Value: 1}, nil, nil
}

// openIndex builds the secondary index a create command defines over this
// engine's storage and returns it with its composed key scope. It does not
// clear, backfill or publish the index. The apply path (handleIndexCreate)
// and the restore path (restoreIndexes) both build through it, so an index
// restored on open is configured exactly as the create configured it.
func (e *MVCCEngine) openIndex(name string, opts protocol.IndexCreateOptions) (*index.StoragePebbleIndex, []byte, error) {
	cfg := indexConfigFor(name, opts)
	log := e.logger
	if log == nil {
		log = defaultLogger()
	}
	idx, err := index.NewStoragePebbleIndex(e.stg, cfg, log)
	if err != nil {
		return nil, nil, err
	}
	// The key prefix every key this index may hold must carry: the namespace
	// read back off the name plus the prefix the creator declared. It bounds
	// both the create's backfill and every subsequent maintenance call
	// (go-qrdb#410).
	return idx, ComposeIndexScope(name, opts.KeyPrefix), nil
}

// indexConfigFor is the configuration of the index a create applied with
// opts opens (openIndex). The duplicate checks a strict create runs ahead
// of its backfill (revisedUniqueDuplicates, the rescope check) read the
// records through this same configuration, so they compare values exactly
// as the index's own unique constraint does; a create without UniqueStrict
// compares as the release before the flag did (UniqueCheckConfig).
func indexConfigFor(name string, opts protocol.IndexCreateOptions) index.IndexConfig {
	// Sparse is carried on the config for fidelity with the command, but no
	// Index implementation reads it: skipping absent fields happens in the
	// backfill/maintenance callers (see indexing.go), not in the index.
	cfg := index.IndexConfig{
		Name:      name,
		Type:      index.IndexTypeNormal,
		Unique:    opts.Unique,
		Sparse:    opts.Sparse,
		ValueType: IndexCreateValueType(opts),
		// A create builds the index now, so its terms are written at the
		// current encoding; the create path's clear removes any written
		// earlier, and a restored index was built by such a create.
		EncodingVersion: index.NumericEncodingVersion,
		// Text entries are written and read in the encoding the command asks
		// for, which it asks for only once every replica can
		// (featuregate.IndexKeyOrder). A restored index takes it from its
		// catalog record, the create payload, so it is read in the encoding
		// its entries were written in.
		TextEncoding: IndexCreateTextEncoding(opts),
		// The key scope the creator declared, relative to the namespace the
		// name carries. Recorded on the config so the index's definition is
		// complete; the apply path reads the composed scope out of
		// e.indexScopes (go-qrdb#410).
		KeyPrefix: opts.KeyPrefix,
		Owner:     opts.Owner,
		// Derived from the command instead of left at its zero value. This
		// engine used to discard the flag, so an index:"case_insensitive"
		// definition became a case-SENSITIVE index and a lookup for "Alpha"
		// over a stored "alpha" answered empty with a nil error (go-qrdb#34).
		CaseSensitive: !opts.CaseInsensitive,
	}
	if opts.Unique {
		cfg.Type = index.IndexTypeUnique
	}
	return cfg
}

// revisedUniqueDuplicates refuses a unique value-ordered text create of the
// revised form -- the create backfillIndexInBatchStrict builds -- that
// carries protocol.IndexCreateOptions.KeyOrderUnique or
// protocol.IndexCreateOptions.UniqueStrict when the records in its scope,
// read through the apply batch the backfill reads, hold a value twice
// (go-qrdb#2677). The create's index is unique, so a backfill that skipped
// the second record would commit a unique index that does not index a
// record in its scope, with its catalog record. The refusal is an
// application conflict, answered before the existing index leaves the apply
// view or anything is cleared, so the create writes neither index entries
// nor a catalog record and the Update commits the other entries. A create
// with neither flag -- every revised create of the release that introduced
// KeyOrderRecord -- reports false, and its backfill skips the second record
// of a duplicated value as that release does, so members of both releases
// reach the same state (go-qrdb#2752). Any other create reports false and
// applies as before.
func revisedUniqueDuplicates(store *mvcc.Store, batch storage.Batch, name, fieldName string, valueType index.IndexValueType, opts protocol.IndexCreateOptions) (sm.Result, bool, error) {
	// The check runs for exactly the creates the strict backfill builds
	// (revisedStrictBackfill), so a unique create that reaches that backfill
	// carrying KeyOrderUnique or UniqueStrict has always had its records
	// checked first. A revised create with neither flag is not refused, as
	// the release that introduced KeyOrderRecord does not refuse it
	// (go-qrdb#2752); only its backfill skips the duplicate.
	strict := revisedStrictBackfill(opts, valueType)
	if !strict || !opts.Unique || (!opts.KeyOrderUnique && !opts.UniqueStrict) {
		return sm.Result{}, false, nil
	}
	scope := ComposeIndexScope(name, opts.KeyPrefix)
	check := NewUniqueScopeCheck(fieldName, scope, UniqueCheckConfig(indexConfigFor(name, opts), valueType, opts))
	start, end := strictBackfillRange(scope, opts.UniqueStrict)
	conflict, err := check.ScanConflict(func() ([]*service.KeyValue, error) {
		kvs, _, _, err := store.RangeInBatch(batch, start, end)
		return kvs, err
	})
	if err != nil {
		return sm.Result{}, false, err
	}
	if !conflict {
		return sm.Result{}, false, nil
	}
	return sm.Result{Data: indexdef.UniqueConflict(name)}, true, nil
}

// revisedStrictBackfill reports whether a create applied with opts, of
// value type valueType, backfills through backfillIndexInBatchStrict: a
// value-ordered text create of the revised form that clears and backfills
// in the apply batch. revisedUniqueDuplicates checks the records of every
// unique create this reports true for, and handleIndexCreate sends exactly
// these creates to the strict backfill, so no unique create reaches it
// unchecked.
func revisedStrictBackfill(opts protocol.IndexCreateOptions, valueType index.IndexValueType) bool {
	return (opts.Rescope || opts.Catalog) && opts.KeyOrderRecord && opts.KeyOrder && valueType != index.IndexValueTypeNumeric
}

// backfillStrictPutHook, when set, answers each insert of
// backfillIndexInBatchStrict in place of the index (backfillStrictPut) with
// the error it returns. It is nil outside tests, which use it to inject an
// insert failure -- a storage failure or a unique conflict -- where the
// index's own would be returned.
var backfillStrictPutHook func(key []byte) error

// backfillStrictPut inserts one backfilled entry into idx in batch, or
// returns the error backfillStrictPutHook answers for key when a test set it.
func backfillStrictPut(batch storage.Batch, idx interface {
	PutBatch(storage.Batch, []byte, []byte) error
}, key, value []byte) error {
	if backfillStrictPutHook != nil {
		if err := backfillStrictPutHook(key); err != nil {
			return err
		}
	}
	return idx.PutBatch(batch, key, value)
}

// backfillIndexInBatchStrict is BackfillIndexInBatch for a value-ordered text
// create of the revised form: a scan failure and an insert failure are
// returned rather than logged, so the create fails and its batch does not
// commit. A unique create carrying KeyOrderUnique or UniqueStrict whose
// records hold a value twice is refused before it reaches here
// (revisedUniqueDuplicates). A unique conflict the backfill still meets is
// returned too when uniqueStrict is set
// (protocol.IndexCreateOptions.UniqueStrict): the index would otherwise
// commit without an entry for a record in its scope. Without the flag the
// conflicting entry is logged and skipped, as the release before the flag
// does, so every member applies the command alike.
func backfillIndexInBatchStrict(batch storage.Batch, scanner func() ([]*service.KeyValue, error), idx interface {
	PutBatch(storage.Batch, []byte, []byte) error
}, fieldName string, scope []byte, uniqueStrict bool) error {
	kvs, err := scanner()
	if err != nil {
		return fmt.Errorf("engine: index backfill scan of field %q: %w", fieldName, err)
	}
	for _, kv := range kvs {
		if len(kv.Value) == 0 || !KeyInScope(scope, kv.Key) {
			continue
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(kv.Value, &fields) != nil {
			continue
		}
		raw, exists := fields[fieldName]
		if !exists {
			continue
		}
		if err := backfillStrictPut(batch, idx, kv.Key, UnquoteJSON(raw)); err != nil {
			if !uniqueStrict && qrdberrors.Is(err, qrdberrors.ErrConflict) {
				slog.Warn("engine: index backfill entry failed; index built without this entry",
					"field", fieldName, "key", string(kv.Key), "error", err)
				continue
			}
			return fmt.Errorf("engine: index backfill of key %q: %w", kv.Key, err)
		}
	}
	return nil
}

// publishIndex records idx and its definition in the engine's five index
// maps. The caller holds e.indexMu.
func (e *MVCCEngine) publishIndex(name, fieldName string, idx index.Index, scope []byte, opts protocol.IndexCreateOptions) {
	e.holdReaderIndexes()
	e.indexes[name] = idx
	e.indexFields[name] = fieldName
	e.indexScopes[name] = scope
	e.indexOwners[name] = opts.Owner
	e.indexValueTypes[name] = IndexCreateValueType(opts)
	// The flag covers text indexes only (handleIndexCreate): a numeric index
	// is never marked, whether a create or a restore publishes it.
	if opts.KeyOrderRecord && IndexCreateValueType(opts) != index.IndexValueTypeNumeric {
		e.indexKeyOrderRecord[name] = true
	} else {
		delete(e.indexKeyOrderRecord, name)
	}
	if uniqueStrictBuild(opts) {
		e.indexUniqueStrict[name] = true
	} else {
		delete(e.indexUniqueStrict, name)
	}
	e.indexPublishPending = true
}

// uniqueStrictBuild reports whether a create applied with opts -- or the
// catalog record it wrote, read back by restoreIndexes -- built a unique
// value-ordered text index through the strict backfill with UniqueStrict
// set (handleIndexCreate), so the index skipped no entry.
func uniqueStrictBuild(opts protocol.IndexCreateOptions) bool {
	return (opts.Rescope || opts.Catalog) && opts.KeyOrderRecord && opts.KeyOrder && opts.Unique && opts.UniqueStrict &&
		IndexCreateValueType(opts) != index.IndexValueTypeNumeric
}

// batchClearableIndex is an index that can stage the removal of its entries
// into an apply batch, so the removal commits with the rest of the batch.
// Every index the engine opens (index.StoragePebbleIndex) is one.
type batchClearableIndex interface {
	ClearBatch(batch storage.Batch) error
}

// unpublishIndex removes name from the apply view and retires idx: readers
// keep it until the batch removing it commits (publishReaderIndexes), and
// it is closed then. The caller holds e.indexMu.
func (e *MVCCEngine) unpublishIndex(name string, idx index.Index) {
	e.holdReaderIndexes()
	delete(e.indexes, name)
	delete(e.indexFields, name)
	delete(e.indexScopes, name)
	delete(e.indexOwners, name)
	delete(e.indexValueTypes, name)
	delete(e.indexKeyOrderRecord, name)
	delete(e.indexUniqueStrict, name)
	e.indexRetired = append(e.indexRetired, idx)
	e.indexPublishPending = true
}

// publishReaderIndexes makes the apply view's index set the one readers see
// and closes the indexes it replaced. It runs only after the batch the
// creates and drops were applied in has committed.
func (e *MVCCEngine) publishReaderIndexes() {
	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	if !e.indexPublishPending {
		return
	}
	e.readerIndexes = nil
	e.readerIndexFields, e.readerIndexScopes = nil, nil
	// A mark whose instance readers can no longer reach goes: the index was
	// dropped, or a create replaced it with one rebuilt from the records.
	for name, cleared := range e.clearedByDrop {
		if idx, ok := e.indexes[name]; !ok || idx != cleared.idx {
			delete(e.clearedByDrop, name)
		}
	}
	for _, idx := range e.indexRetired {
		_ = idx.Close()
	}
	e.indexRetired = nil
	e.indexPublishPending = false
}

// holdReaderIndexes snapshots the committed index set for readers before the
// first create or drop of a batch changes the apply view. The caller holds
// e.indexMu.
func (e *MVCCEngine) holdReaderIndexes() {
	if e.indexPublishPending {
		return
	}
	e.readerIndexes = maps.Clone(e.indexes)
	e.readerIndexFields = maps.Clone(e.indexFields)
	e.readerIndexScopes = maps.Clone(e.indexScopes)
	e.indexPublishPending = true
}

// withdrawReaderIndex takes name out of the reader view at once. A create or
// drop applied without the index-catalog feature rewrites the index's
// committed entries directly, outside the apply batch, as a member that
// predates the feature does; moving that write after the commit would change
// the keys the group stores. Readers therefore stop seeing the index before
// its committed entries change, rather than read it half cleared, and see
// whatever the batch publishes once it commits. Callers hold indexMu.
func (e *MVCCEngine) withdrawReaderIndex(name string) {
	e.holdReaderIndexes()
	delete(e.readerIndexes, name)
}

// readerIndexSet is the index set a reader sees: the committed snapshot
// while a batch's creates or drops are applied but not committed, the apply
// view otherwise. The caller holds e.indexMu (read or write).
func (e *MVCCEngine) readerIndexSet() map[string]index.Index {
	if e.indexPublishPending {
		return e.readerIndexes
	}
	return e.indexes
}

// readerIndexDefinition is the field and the composed key scope of the index
// name of the set a reader sees (readerIndexSet). The caller holds e.indexMu
// (read or write).
func (e *MVCCEngine) readerIndexDefinition(name string) (string, []byte) {
	if e.indexPublishPending {
		return e.readerIndexFields[name], e.readerIndexScopes[name]
	}
	return e.indexFields[name], e.indexScopes[name]
}

// handleIndexDrop removes a secondary index and clears all its entries.
// If the index does not exist the operation is a no-op; Raft state machine
// handlers must be idempotent so that cleanup proposals (e.g. deferred test
// teardown) do not return a fatal Apply error that would stall consensus.
func (e *MVCCEngine) handleIndexDrop(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	name, dropOpts, err := protocol.DecodeIndexDropOpts(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	e.indexMu.Lock()
	idx, ok := e.indexes[name]
	if !ok {
		// Index already gone — idempotent success.
		e.indexMu.Unlock()
		return sm.Result{Value: 1}, nil, nil
	}
	// An owner-checked drop removes only its caller's index (go-qrdb#426).
	if owner := e.indexOwners[name]; index.CheckDropOwner(name, owner, dropOpts.CheckOwner, dropOpts.Owner) != nil {
		e.indexMu.Unlock()
		return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, owner)}, nil, nil
	}
	// The clear below removes the whole key range of name, so every live
	// index sharing it loses the entries it holds there. The drop writes
	// exactly what a member of the release before writes, so every member of
	// a group keeps the same keys (#2625): it only marks those indexes, and
	// their pages are refused until a create rebuilds them. The mark is held
	// in memory, never written.
	bIdx, clearable := idx.(batchClearableIndex)
	inBatch := clearable && dropOpts.Catalog
	e.markClearedByDrop(name)
	if !inBatch {
		// The clear below writes committed storage directly, before the
		// batch that deletes the catalog record commits. A batch that fails
		// to commit leaves that record, and the index restored from it
		// (resyncIndexes) holds the cleared range: it carries this mark, so
		// its pages are refused until a create rebuilds it, never served
		// empty and whole (#2625, Codex P1 mvcc_engine.go:4243). A batch that
		// commits drops the index, and its mark with it
		// (publishReaderIndexes).
		if e.clearedByDrop == nil {
			e.clearedByDrop = make(map[string]clearedIndex)
		}
		e.clearedByDrop[name] = clearedIndex{idx: idx, dropped: name, why: selfClearedDrop}
	}
	e.indexMu.Unlock()

	// The entries are removed in the batch that deletes the catalog record,
	// so a batch that fails to commit keeps the definition and every entry.
	// That is only for a drop proposed under the index-catalog feature
	// (dropOpts.Catalog): before it, every member clears the committed
	// entries only, as a member that predates the feature does, so a put
	// and a drop in one batch leave every member the same keys.
	if inBatch {
		if err := bIdx.ClearBatch(batch); err != nil {
			return sm.Result{}, nil, err
		}
	}

	e.indexMu.Lock()
	// The catalog record goes in the same batch as the drop, so a reopened
	// engine does not restore an index the store dropped.
	if err := batch.Delete(index.CatalogKey(name)); err != nil {
		e.indexMu.Unlock()
		return sm.Result{}, nil, err
	}
	// Readers keep the index until the batch dropping it commits; it is
	// closed then (publishReaderIndexes).
	e.unpublishIndex(name, idx)
	if !inBatch {
		e.withdrawReaderIndex(name)
	}
	e.indexMu.Unlock()

	if !inBatch {
		if err := idx.Clear(); err != nil {
			return sm.Result{}, nil, err
		}
	}

	return sm.Result{Value: 1}, nil, nil
}

// ---------------------------------------------------------------------------
// Time-series handlers
// ---------------------------------------------------------------------------

// handleTSWrite stores a single time-series data point.
func (e *MVCCEngine) handleTSWrite(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	if e.ts == nil {
		// Time-series subsystem not configured on this SM: non-fatal
		// application error so the apply loop keeps advancing.
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSWrite(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	// The metric cap is admitted against the apply batch, so a metric an
	// earlier entry of the same batch introduced already counts.
	if err := timeseries.AdmitMetrics(batch, []string{params.Metric}, params.MaxMetrics); err != nil {
		if refusal, ok := MetricLimitResult(err); ok {
			return refusal, nil, nil
		}
		return sm.Result{}, nil, err
	}

	if err := e.ts.Write(batch, params.Metric, params.Value, tsTimestampFromNano(params.Timestamp), params.Tags); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: 1}, nil, nil
}

// handleTSWriteBatch stores multiple time-series data points atomically.
func (e *MVCCEngine) handleTSWriteBatch(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	if e.ts == nil {
		// Time-series subsystem not configured on this SM: non-fatal
		// application error so the apply loop keeps advancing.
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, maxMetrics, err := protocol.DecodeTSWriteBatch(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}
	if err := timeseries.AdmitMetrics(batch, TSBatchMetrics(params), maxMetrics); err != nil {
		if refusal, ok := MetricLimitResult(err); ok {
			return refusal, nil, nil
		}
		return sm.Result{}, nil, err
	}

	points := make([]service.DataPoint, len(params))
	for i, p := range params {
		points[i] = service.DataPoint{
			Metric:    p.Metric,
			Value:     p.Value,
			Timestamp: tsTimestampFromNano(p.Timestamp),
			Tags:      p.Tags,
		}
	}

	if err := e.ts.WriteBatch(batch, points); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: uint64(len(points))}, nil, nil
}

// handleTSWritePoint stores a single validated time-series data point.
func (e *MVCCEngine) handleTSWritePoint(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	if e.ts == nil {
		// Time-series subsystem not configured on this SM: non-fatal
		// application error so the apply loop keeps advancing.
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSWrite(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if err := timeseries.AdmitMetrics(batch, []string{params.Metric}, params.MaxMetrics); err != nil {
		if refusal, ok := MetricLimitResult(err); ok {
			return refusal, nil, nil
		}
		return sm.Result{}, nil, err
	}

	dp := &timeseries.DataPoint{
		Metric:    params.Metric,
		Value:     params.Value,
		Timestamp: tsTimestampFromNano(params.Timestamp),
		Tags:      params.Tags,
	}
	if err := e.ts.WritePoint(batch, dp); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: 1}, nil, nil
}

// handleTSDeleteSeries deletes time-series data matching the request criteria.
func (e *MVCCEngine) handleTSDeleteSeries(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	if e.ts == nil {
		// Time-series subsystem not configured on this SM: non-fatal
		// application error so the apply loop keeps advancing.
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
		req.StartTime = tsTimestampFromNano(params.StartNs)
	}
	if params.EndNs != 0 {
		req.EndTime = tsTimestampFromNano(params.EndNs)
	}

	if err := e.ts.DeleteSeries(batch, req); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: 1}, nil, nil
}

// handleTSSetRetention sets the retention policy for a metric.
func (e *MVCCEngine) handleTSSetRetention(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	if e.ts == nil {
		// Time-series subsystem not configured on this SM: non-fatal
		// application error so the apply loop keeps advancing.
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

	if err := e.ts.SetRetentionPolicy(batch, params.Metric, policy); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: 1}, nil, nil
}

// handleTSApplyRetention deletes points for a metric older than a cutoff
// the proposing leader computed from its own clock and carried in the
// command. Every replica applies it deterministically from cutoffNs and
// the stored retention policy -- a replica never consults its own clock,
// so every replica of the group deletes the identical set of points.
func (e *MVCCEngine) handleTSApplyRetention(_ *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
	if e.ts == nil {
		// Time-series subsystem not configured on this SM: non-fatal
		// application error so the apply loop keeps advancing.
		return statemachine.RefusalResult(&statemachine.ServiceNotConfiguredError{Service: "timeseries"}), nil, nil
	}

	params, err := protocol.DecodeTSApplyRetention(payload)
	if err != nil {
		return sm.Result{}, nil, err
	}

	if err := e.ts.ApplyRetention(batch, params.Metric, tsTimestampFromNano(params.CutoffNs)); err != nil {
		return sm.Result{}, nil, err
	}

	return sm.Result{Value: 1}, nil, nil
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// tsTimestampFromNano converts a nanosecond Unix timestamp to time.Time.
func tsTimestampFromNano(ns int64) time.Time {
	return time.Unix(0, ns)
}

// isInternalKey reports whether k belongs to an internal subsystem's reserved
// namespace and must therefore be excluded from a user-facing key listing.
func isInternalKey(k string) bool {
	return service.IsInternalKey(k)
}

// skipInternalKeyFilter reports whether an enumeration rooted at prefix is the
// owning subsystem reading its own reserved namespace back, in which case the
// filter must not be applied or the subsystem would be hidden from its own
// records.
func skipInternalKeyFilter(prefix string) bool {
	return service.SkipInternalKeyFilter(prefix)
}

// scanChanges returns the distinct keys mutated in the query's inclusive
// revision window, restricted to the query's prefix and sorted ascending.
//
// A key mutated several times in the window appears once: the caller wants the
// SET of affected keys, not the change log. Values are not returned (see
// service.MVCCScanChangesQuery).
//
// No internal-key filtering happens here, matching the MVCCRangeQuery path,
// which likewise returns whatever the requested range contains. The internal
// namespace is excluded by the caller that needs it excluded — for selective
// restore that is service.MVCCKVService, where the refusal is a security
// guard with its own tests, rather than a property a general-purpose query
// silently imposes on every future consumer.
//
// mvcc.Store.ScanChanges fails closed with a *mvcc.RevisionCompactedError when
// a change's data entry has been compacted out from under the scan; that error
// is propagated unchanged so the caller cannot mistake a truncated history for
// a complete one.
func (e *MVCCEngine) scanChanges(r storage.Reader, rev int64, q service.MVCCScanChangesQuery) (*service.MVCCScanChangesResult, error) {
	// The scan reads committed storage through r, so it reports rev, the
	// newest revision r shows: a caller resuming after the apply counter
	// would skip an open batch's changes, which this scan cannot see yet.
	result := &service.MVCCScanChangesResult{Revision: rev}

	// The change log of a compacted keyspace is gone at and below its floor,
	// so a window starting there would report an incomplete set of changed
	// keys as if it were complete. Refuse it, as a historical read is refused.
	if floor := e.store.CompactedRevisionForPrefix(q.Prefix); q.StartRevision <= floor {
		return nil, &mvcc.RevisionCompactedError{Requested: q.StartRevision, Compacted: floor}
	}

	seen := make(map[string]struct{})
	inPrefix := func(key []byte) bool { return bytes.HasPrefix(key, q.Prefix) }

	err := e.store.ScanChangesFrom(r, q.StartRevision, q.EndRevision, inPrefix, func(ch mvcc.Change) bool {
		key := string(ch.Key)
		if _, dup := seen[key]; dup {
			return true
		}
		if q.Limit > 0 && int64(len(result.Keys)) >= q.Limit {
			result.Truncated = true
			return false
		}
		seen[key] = struct{}{}
		result.Keys = append(result.Keys, key)
		return true
	})
	if err != nil {
		return nil, err
	}

	sort.Strings(result.Keys)
	return result, nil
}

// Compile-time assertion.
var _ Engine = (*MVCCEngine)(nil)
