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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	qkv "github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Compile-time interface checks.
var (
	_ Engine           = (*KVEngine)(nil)
	_ EntityRegisterer = (*KVEngine)(nil)
)

// kvHandler processes a single decoded kv.Command and returns the result.
type kvHandler func(e *KVEngine, cmd kv.Command) (sm.Result, error)

// extHandler processes a decoded extended protocol payload and returns the result.
type extHandler func(payload []byte) (sm.Result, error)

// KVEngine is a bare-bones key-value engine that wraps storage.Storage
// directly for maximum speed. It supports basic Put, Get, Delete, List,
// and Scan operations with optional secondary indexes and watch
// notifications. No MVCC overhead, no revision tracking, no leases,
// no time-series.
type KVEngine struct {
	stg         storage.Storage
	indexes     map[string]index.Index
	indexFields map[string]string
	// indexScopes holds the key scope of each index by name: the byte prefix
	// every key it indexes must carry (see ComposeIndexScope). A nil entry is
	// an index with no derivable and no declared scope, which covers the whole
	// state machine.
	indexScopes map[string][]byte
	// indexOwners holds the owner recorded for each index created through
	// OpIndexCreate (index.IndexConfig.Owner, go-qrdb#426). An absent entry
	// is the empty owner: the explicit index API, and every index registered
	// locally rather than through a command.
	indexOwners map[string]string
	// indexValueTypes holds the term encoding each index created through
	// OpIndexCreate was built with (see IndexCreateValueType). An absent entry
	// is a string index.
	indexValueTypes map[string]index.IndexValueType
	// indexMu guards the index maps (indexes, compoundIndexes and the
	// definitions beside them) and restoreErr against the index reads of
	// Lookup, which a caller such as LocalBackend.SyncRead runs beside the
	// apply path: an index create, drop or registration holds it for
	// writing, an index query, scan, page or list for reading, so no read
	// iterates a map a lifecycle change is writing, or decides a page over
	// an index set half changed (#2625).
	indexMu sync.RWMutex
	// indexKeyOrderRecord marks, by name, each text index a create of the
	// revised form (protocol.IndexCreateOptions.KeyOrderRecord) built and
	// recorded in the index catalog: a later rebuild keeps the form and
	// rewrites the record, and a drop removes it.
	indexKeyOrderRecord map[string]bool
	// indexUniqueStrict marks, by name, each unique text index a revised
	// create carrying protocol.IndexCreateOptions.UniqueStrict built
	// (kvUniqueStrictBuild): its backfill skipped no entry. A revised create
	// without the flag -- one applied before go-qrdb#2677 included -- can
	// skip one, so the first strict create over an unmarked unique index of
	// its definition checks the records and rebuilds it rather than report
	// success. The catalog record carries the flag, so a restored index
	// takes the mark from it.
	indexUniqueStrict map[string]bool
	// restoreErr is the failure that leaves the engine's index set not known
	// to match storage: restoring the indexes the catalog records when the
	// engine opened (restoreIndexes), or a revised create whose batch commit
	// failed with an unknown outcome (revisedCommitError). Update,
	// PutWithIndexes, DeleteWithIndexes and RegisterEntityType refuse with it
	// while it is set, so no write applies over an index set storage does not
	// hold, and Lookup refuses every index query, scan, page and list with it,
	// so none answers from an index set storage does not hold. Only an engine
	// opened again over the storage (NewKVEngine) clears it.
	restoreErr error
	// clearedIndexes holds, by name, each index instance whose entries were
	// cleared in part (clearedIndex), and a page of it is refused until a
	// create rebuilds it: the create of an index sharing its key range
	// (indexNamesOverlap) clears that whole range before it builds, the
	// entries of this one in it included, and neither its backfill nor its
	// drop puts them back (markClearedRange, #2625, Codex P1
	// kv_engine.go:2335); or a fresh engine restored it without an entry its
	// records give it (markRestoredIndexes). Guarded by indexMu.
	clearedIndexes map[string]clearedIndex
	entityIndexes  map[string][]EntityIndex
	// compoundIndexes stores compound (multi-field) indexes keyed by
	// their fully-qualified name (e.g., "mydb.messages.ConversationID_Timestamp").
	compoundIndexes map[string]*index.CompoundIndex
	// compoundIndexFields maps compound index name to an ordered list of
	// JSON field names used for value extraction during updates.
	compoundIndexFields map[string][]string
	// compoundIndexScopes holds the key scope of each compound index by name,
	// exactly as indexScopes does for single-field indexes.
	compoundIndexScopes map[string][]byte
	hub                 *watch.Hub
	logger              *logger.Logger
	handlers            map[byte]kvHandler
	extHandlers         map[byte]extHandler
	// indexMgr owns every vector namespace's in-memory ANN index. Nil is a
	// valid, fully no-op configuration; see MVCCEngine's matching field.
	indexMgr *VectorIndexManager
	// database is the optional database namespace prefix for index names.
	// When non-empty, RegisterEntityType prefixes index names as
	// "{database}.{entityType}.{FieldName}" for per-database isolation.
	database string
}

// KVOption configures a KVEngine instance.
type KVOption func(*KVEngine)

// WithKVWatchHub attaches a watch.Hub for real-time change notifications
// on Put and Delete operations.
func WithKVWatchHub(hub *watch.Hub) KVOption {
	return func(e *KVEngine) {
		e.hub = hub
	}
}

// WithKVLogger attaches a logger for index creation and entity registration
// diagnostics.
func WithKVLogger(log *logger.Logger) KVOption {
	return func(e *KVEngine) {
		e.logger = log
	}
}

// WithKVDatabase sets the database namespace prefix for index names.
// When non-empty, RegisterEntityType prefixes index names as
// "{database}.{entityType}.{FieldName}" to isolate indexes across databases.
// Leave empty for backward-compatible single-database behaviour.
func WithKVDatabase(database string) KVOption {
	return func(e *KVEngine) {
		e.database = database
	}
}

// WithKVVectorIndex attaches a vector index manager; see
// WithMVCCVectorIndex, MVCCEngine's matching option, for dir and enc.
func WithKVVectorIndex(dir string, enc *atrest.Encryptor) KVOption {
	return func(e *KVEngine) {
		e.indexMgr = NewVectorIndexManager(dir, enc)
	}
}

// NewKVEngine creates a KVEngine backed by the given storage.
func NewKVEngine(stg storage.Storage, opts ...KVOption) *KVEngine {
	e := &KVEngine{
		stg:                 stg,
		indexes:             make(map[string]index.Index),
		indexFields:         make(map[string]string),
		indexScopes:         make(map[string][]byte),
		indexOwners:         make(map[string]string),
		indexValueTypes:     make(map[string]index.IndexValueType),
		indexKeyOrderRecord: make(map[string]bool),
		indexUniqueStrict:   make(map[string]bool),
		entityIndexes:       make(map[string][]EntityIndex),
		compoundIndexes:     make(map[string]*index.CompoundIndex),
		compoundIndexFields: make(map[string][]string),
		compoundIndexScopes: make(map[string][]byte),
	}
	for _, opt := range opts {
		opt(e)
	}
	e.handlers = e.buildHandlers()
	e.extHandlers = e.buildExtHandlers()
	// The indexes a create of the revised form recorded are restored from
	// the catalog, so an engine reopened over the storage serves the
	// definitions it holds (go-qrdb#2677).
	e.restoreErr = e.restoreIndexes()
	if e.restoreErr == nil {
		e.markRestoredIndexes()
	}
	return e
}

// Type returns the engine type identifier.
func (e *KVEngine) Type() string { return "kv" }

// WarmVectorIndex populates the engine's vector index manager from the
// records already committed to its storage. See MVCCEngine.WarmVectorIndex.
func (e *KVEngine) WarmVectorIndex() error {
	return e.indexMgr.Warm(e.stg)
}

// VectorIndex returns the engine's vector index manager, or nil when
// WithKVVectorIndex was not given at construction.
func (e *KVEngine) VectorIndex() *VectorIndexManager {
	return e.indexMgr
}

// Update applies a batch of entries to the underlying storage engine.
// Each entry is decoded using the base KV wire protocol first. If that
// fails, the extended protocol is tried to support index operations.
// MVCC, lease, transaction, and time-series opcodes are refused with
// UnsupportedOperationError, which travels back in the result payload rather
// than halting Apply (statemachine.ResolveApplyError; go-qrdb#520). An entry
// undecodable by both protocols yields an application-error result (see
// CommandDecodeError) rather than being silently reported as applied.
//
// An engine whose index catalog could not be restored when it opened
// (restoreIndexes) applies nothing: Update returns that error, with every
// result failed, and so does a call with no entries, which is how an opener
// checks the engine before handing it out (sdk.NewEmbeddedKVStore).
func (e *KVEngine) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	if e.restoreErr != nil {
		for i := range results {
			results[i] = sm.Result{Value: 1}
		}
		return e.restoreErr
	}
	for i := range entries {
		// #nosec G602 -- i ranges over entries.
		result, err := e.apply(entries[i].Cmd)
		// #nosec G602 -- i ranges over entries.
		resolved, stop, applyErr := statemachine.ResolveApplyError(slog.Default(), entries[i].Index, result, err)
		if stop {
			// The failure marker predates the classifier and is kept: Raft
			// discards results for a halted Apply, but LocalBackend calls
			// Update directly and reads them.
			// #nosec G602 -- the sm.StateMachine Update contract pre-allocates results with len(results) == len(entries), and i ranges over entries.
			results[i] = sm.Result{Value: 1}
			return applyErr
		}
		// #nosec G602 -- the sm.StateMachine Update contract pre-allocates results with len(results) == len(entries), and i ranges over entries.
		results[i] = resolved
	}
	return nil
}

// apply dispatches one complete command. It is the single dispatch point for
// a log entry, the inner command of an OpGuarded entry and an inner command
// of an OpIndexedWrite entry this engine has no indexed body for, so they can
// never disagree about which opcodes this engine serves.
func (e *KVEngine) apply(data []byte) (sm.Result, error) {
	// Try base KV protocol (OpPut=1, OpDelete=3).
	cmd, err := kv.DecodeCommand(data)
	if err == nil {
		handler, ok := e.handlers[cmd.Op]
		if !ok {
			return sm.Result{}, &UnsupportedOperationError{Op: cmd.Op}
		}
		return handler(e, cmd)
	}

	// Try extended protocol for index and batch operations.
	extCmd, extErr := protocol.DecodeCommand(data)
	if extErr != nil {
		// Undecodable by both protocols: this is a deterministic consequence
		// of the specific committed bytes (corruption or a version-skewed
		// writer), not engine state. Surface it as an application error
		// rather than reporting Value:1 (SUCCESS) — silently dropping the
		// write — or returning a Go error, which would stall consensus.
		decErr := &CommandDecodeError{KVErr: err, ExtErr: extErr}
		return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorCorrupt, decErr.Error())}, nil
	}
	extFn, ok := e.extHandlers[extCmd.Op]
	if !ok {
		return sm.Result{}, &UnsupportedOperationError{Op: extCmd.Op}
	}
	return extFn(extCmd.Payload)
}

// handleIndexedWrite applies an OpIndexedWrite entry: the inner put or swap
// under the form's index rule (see putKV and compareAndSwap). The inner
// commands this engine does not serve alone, the MVCC ones, go through apply
// and get the refusal they get there.
func (e *KVEngine) handleIndexedWrite(payload []byte) (sm.Result, error) {
	inner, err := protocol.DecodeIndexedWrite(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	switch inner[0] {
	case kv.OpPut:
		// One that does not decode falls through to apply, which reports it.
		if cmd, derr := kv.DecodeCommand(inner); derr == nil {
			return e.putKV(cmd, true)
		}
	case protocol.OpCompareAndSwap:
		return e.compareAndSwap(inner[1:], true)
	}
	return e.apply(inner)
}

// handleGuarded applies an OpGuarded entry. The guard is read through
// e.stg.Get -- the read handleCompareAndSwap uses -- and the inner command is
// applied through apply only when every compare holds. A refused guard is a
// successful application that changes nothing (see protocol.OpGuarded).
func (e *KVEngine) handleGuarded(payload []byte) (sm.Result, error) {
	compares, inner, err := protocol.DecodeGuarded(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	// No compare may read the reserved vector namespace, checked BEFORE the
	// guard is evaluated: whether the guard held is itself the oracle bit
	// here, so the refusal must come before evaluation, not after (go-qrdb
	// vector-replicated review, B3-residual).
	if err := vector.RefuseForgedKeys(statemachine.CompareKeys(compares)...); err != nil {
		return sm.Result{Value: 1}, err
	}
	// Checked BEFORE the guard is evaluated, and as a REFUSAL rather than
	// through e.stg.Get below -- see pkg/store/pebble.go's
	// pebbleHandleGuarded for why: a reserved key reaching the reader
	// surfaces as *protocol.GuardReadError only on a genuine storage fault,
	// which halts apply, and a compare's result is observable to the
	// proposer regardless of outcome.
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(compares)...); refused {
		return res, nil
	}
	refusedKey, ok, err := protocol.EvaluateGuard(compares, e.stg.Get)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	if !ok {
		return sm.Result{Data: protocol.EncodeGuardRefusal(refusedKey)}, nil
	}
	return e.apply(inner)
}

// Lookup performs a read query against the storage engine. Supported
// query types:
//   - []byte: interpreted as a key for Get
//   - string: interpreted as a key for Get
//   - kv.ListQuery: lists keys matching the prefix
//   - *statemachine.PrefixQuery: scans keys matching the prefix
//   - index.IndexQueryRequest: exact-match index query
//   - index.IndexScanRequest: range index scan
//   - index.IndexPageRequest: one bounded page of an index (*index.Page)
//   - index.IndexListRequest: list all index names
//   - index.IndexDefinitionRequest: the owner and value type of the named index
//
// All other types return InvalidQueryError. While the engine's index set is
// not known to match storage (restoreErr), every index query, scan, page and
// list is refused with that error rather than answered from it.
func (e *KVEngine) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	switch query.(type) {
	case index.IndexQueryRequest, index.IndexScanRequest, index.IndexPageRequest, index.IndexListRequest,
		index.IndexDefinitionRequest, index.CompoundIndexQueryRequest, index.CompoundIndexScanRequest:
		// An index create, drop or registration changes the index maps
		// under indexMu: an index read holds it for reading to its end.
		e.indexMu.RLock()
		defer e.indexMu.RUnlock()
		if e.restoreErr != nil {
			return nil, e.restoreErr
		}
	}
	switch q := query.(type) {
	case []byte:
		return e.lookupKey(q)

	case string:
		return e.lookupKey([]byte(q))

	case kv.ListQuery:
		return e.listKeys(q.Prefix)

	case *statemachine.PrefixQuery:
		return e.scanPrefix(q)

	case statemachine.PrefixQuery:
		return e.scanPrefix(&q)

	case index.IndexQueryRequest:
		return e.lookupIndexQuery(q)

	case index.IndexScanRequest:
		return e.lookupIndexScan(q)

	case index.IndexPageRequest:
		return e.lookupIndexPage(q)

	case index.IndexListRequest:
		return e.lookupIndexList()

	case index.IndexDefinitionRequest:
		if _, ok := e.indexes[q.IndexName]; !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return index.IndexDefinition{Owner: e.indexOwners[q.IndexName], ValueType: e.indexValueTypes[q.IndexName]}, nil

	case index.CompoundIndexQueryRequest:
		return e.lookupCompoundIndexQuery(q)

	case index.CompoundIndexScanRequest:
		return e.lookupCompoundIndexScan(q)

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

// Close releases all resources held by secondary indexes. The
// underlying storage is not closed by the engine; ownership remains
// with the caller.
func (e *KVEngine) Close(_ context.Context) error {
	for _, idx := range e.indexes {
		_ = idx.Close()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Handler builders
// ---------------------------------------------------------------------------

// buildHandlers creates the base KV protocol handler dispatch map.
func (e *KVEngine) buildHandlers() map[byte]kvHandler {
	return map[byte]kvHandler{
		kv.OpPut:         kvHandlePut,
		kv.OpPutIfAbsent: kvHandlePutIfAbsent,
		kv.OpDelete:      kvHandleDelete,
	}
}

// buildExtHandlers creates the extended protocol handler dispatch map.
// Index, batch, the single-key guarded verbs, the multi-key compare-and-
// execute transaction, guarded writes (protocol.OpGuarded) and the indexed write
// form (protocol.OpIndexedWrite) are supported; MVCC-, lease-, and time-series-specific
// opcodes are absent and will trigger UnsupportedOperationError.
func (e *KVEngine) buildExtHandlers() map[byte]extHandler {
	return map[byte]extHandler{
		protocol.OpIndexCreate:        e.handleIndexCreate,
		protocol.OpIndexDrop:          e.handleIndexDrop,
		protocol.OpBatch:              e.handleBatch,
		protocol.OpDeleteRange:        e.handleDeleteRange,
		protocol.OpCompareAndDelete:   e.handleCompareAndDelete,
		protocol.OpCompareAndSwap:     e.handleCompareAndSwap,
		protocol.OpSwapErasingHistory: e.handleSwapErasingHistory,
		protocol.OpTransaction:        e.handleTransaction,
		protocol.OpGuarded:            e.handleGuarded,
		protocol.OpIndexedWrite:       e.handleIndexedWrite,
		protocol.OpImportStage:        e.handleImportStage,

		// Vector engine: the file/objstore backends compose KVEngine (no
		// MVCC), and "every engine on every backend" includes them
		// (docs/vectors/engineering.md "Target: the vector engine"). Each
		// call opens its own batch and commits it, exactly as handleBatch
		// does, because KVEngine -- unlike MVCCEngine -- does not share one
		// batch across the entries packed into a single Update call.
		protocol.OpVectorNamespaceCreate:  e.adaptVectorHandler(protocol.OpVectorNamespaceCreate, applyVectorNamespaceCreate),
		protocol.OpVectorNamespaceDelete:  e.adaptVectorHandler(protocol.OpVectorNamespaceDelete, applyVectorNamespaceDelete),
		protocol.OpVectorUpsert:           e.adaptVectorHandler(protocol.OpVectorUpsert, applyVectorUpsert),
		protocol.OpVectorBatchUpsert:      e.adaptVectorHandler(protocol.OpVectorBatchUpsert, applyVectorBatchUpsert),
		protocol.OpVectorDelete:           e.adaptVectorHandler(protocol.OpVectorDelete, applyVectorDelete),
		protocol.OpVectorBatchDelete:      e.adaptVectorHandler(protocol.OpVectorBatchDelete, applyVectorBatchDelete),
		protocol.OpVectorUpdateMetadata:   e.adaptVectorHandler(protocol.OpVectorUpdateMetadata, applyVectorUpdateMetadata),
		protocol.OpVectorIndexReconfigure: e.adaptVectorHandler(protocol.OpVectorIndexReconfigure, applyVectorIndexReconfigure),
	}
}

// adaptVectorHandler lifts a vector apply function into the extHandler shape
// KVEngine's dispatch table requires: it opens a batch over e.stg, runs fn,
// and commits only when fn reports no error -- a refusal (one of
// pkg/vector's typed errors) and a fault both leave the batch uncommitted,
// which for a refusal is correct because every vector apply function
// validates before it writes (see vector_handlers.go's package doc comment).
//
// op names which of the eight vector opcodes fn applies, so this can compute
// the command's index effect (vectorIndexEffects) through the SAME batch fn
// just staged into, before that batch commits -- and apply it to the index
// manager only AFTER the commit succeeds (docs/vectors/engineering.md "Apply
// and the index"), exactly as MVCCEngine.UpdateEntries and
// MVCCEngine.ApplyVectorIndexEffects do for the raft-backed engine.
func (e *KVEngine) adaptVectorHandler(op byte, fn func(storage.Batch, []byte) (sm.Result, error)) extHandler {
	return func(payload []byte) (sm.Result, error) {
		batch := e.stg.Batch()
		defer func() { _ = batch.Close() }()

		preNextID := vectorBatchUpsertPreNextID(batch, protocol.Command{Op: op, Payload: payload})

		result, err := fn(batch, payload)
		if err != nil {
			return result, err
		}

		effects, eerr := vectorIndexEffects(batch, op, payload, result, preNextID)
		if eerr != nil {
			return sm.Result{}, eerr
		}

		if err := batch.Commit(); err != nil {
			return sm.Result{}, err
		}

		e.indexMgr.ApplyEffects(effects)
		return result, nil
	}
}

// ---------------------------------------------------------------------------
// Base KV handlers
// ---------------------------------------------------------------------------

// kvHandlePut stores a key-value pair, updates secondary indexes atomically
// in the same batch, and emits a watch notification after commit.
func kvHandlePut(e *KVEngine, cmd kv.Command) (sm.Result, error) {
	return e.putKV(cmd, false)
}

// checkIndexedWriteUnique is the unique check of the indexed write form: it
// returns the conflict when writing value at key breaks a unique index in
// scope, single-field or compound.
func (e *KVEngine) checkIndexedWriteUnique(batch storage.Batch, key, value []byte) error {
	if err := CheckUniqueViolation(batch, e.indexes, e.indexFields, e.indexScopes, key, value); err != nil {
		return err
	}
	return checkCompoundUniqueBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, []indexedWrite{{Key: key, Value: value}}, batch.Get)
}

// putKV is the body of a base KV put. indexed is true for a put in the form
// protocol.OpIndexedWrite: unique compound indexes are then checked before
// anything is queued, and a value that is not a JSON object still removes the
// index entries of the value it replaces. A plain put keeps those entries, as
// the logs that hold one were applied.
func (e *KVEngine) putKV(cmd kv.Command, indexed bool) (sm.Result, error) {
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil
	}
	if err := vector.RefuseForgedKeys(cmd.Key); err != nil {
		return sm.Result{Value: 1}, err
	}
	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	// Read previous value for index cleanup and watch notification.
	var prevKv *qkv.KeyValue
	if len(e.indexes) > 0 || e.hub != nil || (indexed && len(e.compoundIndexes) > 0) {
		oldVal, gerr := e.stg.Get(cmd.Key)
		if gerr != nil {
			return sm.Result{Value: 1}, gerr
		}
		if oldVal != nil {
			prevKv = &qkv.KeyValue{Key: cmd.Key, Value: oldVal}
		}
	}

	// Read-only pre-check before anything is queued: a unique conflict is a
	// non-fatal declined write. A value that is not a JSON object is nothing
	// to index and is written as on main.
	var verr error
	if indexed {
		verr = e.checkIndexedWriteUnique(batch, cmd.Key, cmd.Value)
	} else if len(e.indexes) > 0 {
		verr = CheckUniqueViolation(batch, e.indexes, e.indexFields, e.indexScopes, cmd.Key, cmd.Value)
	}
	if verr != nil {
		res, handled, herr := asAppErrResult(verr)
		if handled {
			return res, nil
		}
		return sm.Result{Value: 1}, herr
	}

	// Queue data write.
	if err := batch.Set(cmd.Key, cmd.Value); err != nil {
		return sm.Result{Value: 1}, err
	}

	// Queue index updates into the SAME batch.
	if len(e.indexes) > 0 {
		if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, cmd.Key, cmd.Value, prevKv, indexed); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	// Queue compound index updates into the SAME batch.
	if len(e.compoundIndexes) > 0 {
		if err := updateCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, cmd.Key, cmd.Value, prevKv, indexed); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	// Commit atomically.
	if err := batch.Commit(); err != nil {
		return sm.Result{Value: 1}, err
	}

	// Watch notification AFTER successful commit.
	if e.hub != nil {
		kvVal := &qkv.KeyValue{Key: cmd.Key, Value: cmd.Value}
		e.hub.NotifyPut(cmd.Key, kvVal, prevKv)
	}

	return sm.Result{Value: uint64(len(cmd.Value))}, nil
}

// kvHandlePutIfAbsent processes a base KV conditional put (kv.OpPutIfAbsent),
// storing only when the key is absent.
//
// The existence check runs HERE, inside the apply path, against the state this
// replica has applied up to this entry's log position — the same input on
// every replica producing the same decision, which is what keeps the replicas
// identical. Checking on the proposer and then proposing a plain Put would be
// a different operation, with a window in which two proposers both observe
// "absent" and both write.
//
// A declined write is a normal outcome reported through Result.Value
// (kv.ResultNotStored), never an error: the caller that lost the race got a
// correct answer, and an error here would stall consensus instead.
//
// It mirrors PebbleStateMachine's pebbleHandlePutIfAbsent and MVCCEngine's
// handleBaseKVPutIfAbsent, which is where this opcode's semantics are defined.
// Without a handler here, every conditional write against a KVEngine-backed
// store failed the entire proposal with UnsupportedOperationError — including
// the claim tenant.IdentityIndex takes before writing an identity record
// (#41). That claim is what stops one tenant from creating a role carrying
// ANOTHER tenant's caller-supplied role id, capturing that id's entry in the
// system-plane index, and silently redirecting every by-id operation an
// administrator performs on it.
func kvHandlePutIfAbsent(e *KVEngine, cmd kv.Command) (sm.Result, error) {
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil
	}
	if err := vector.RefuseForgedKeys(cmd.Key); err != nil {
		return sm.Result{Value: 1}, err
	}
	// Decline before opening a batch: the losing caller writes nothing at all.
	//
	// The read error is PROPAGATED, never folded into "absent". storage.Reader
	// documents a missing key as (nil, nil), so a non-nil error here is a real
	// fault — and treating a fault as absence would overwrite the holder and
	// report ResultStored. Worse, in a replicated group the fault is LOCAL:
	// replicas whose reads succeeded would decline the same entry this one
	// stored, and the group would diverge from an identical log. A genuine
	// non-deterministic fault is exactly the case a state machine must return
	// as a Go error rather than decide.
	existing, gerr := e.stg.Get(cmd.Key)
	if gerr != nil {
		return sm.Result{Value: 1}, gerr
	}
	if existing != nil {
		return sm.Result{Value: kv.ResultNotStored}, nil
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	// Queue data write.
	if err := batch.Set(cmd.Key, cmd.Value); err != nil {
		return sm.Result{Value: 1}, err
	}

	// The guard established the key is absent, so there is no previous value
	// for the index updates to retract: prevKv is nil by construction, not by
	// omission.
	if len(e.indexes) > 0 {
		if err := UpdateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, cmd.Key, cmd.Value, nil); err != nil {
			return sm.Result{Value: 1}, err
		}
	}
	if len(e.compoundIndexes) > 0 {
		if err := UpdateCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, cmd.Key, cmd.Value, nil); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	// Commit atomically.
	if err := batch.Commit(); err != nil {
		return sm.Result{Value: 1}, err
	}

	// Watch notification AFTER successful commit, with no prevKv.
	if e.hub != nil {
		e.hub.NotifyPut(cmd.Key, &qkv.KeyValue{Key: cmd.Key, Value: cmd.Value}, nil)
	}

	return sm.Result{Value: kv.ResultStored}, nil
}

// handleCompareAndDelete removes a key only when its stored value still
// equals the expected one.
//
// The comparison runs HERE, inside the apply path, against the state this
// replica has applied at this entry's log position — the same input on every
// replica producing the same decision. Comparing on the proposer and then
// proposing a plain delete is two operations with a window between them, and
// that window is the whole defect: two releasers both read holder A, the
// first deletes, a third party legitimately claims the now-absent key, and
// the second delete removes THEIR value (#41).
//
// A refused delete is a normal outcome reported through Result.Value
// (protocol.ResultNotDeleted), never an error — the caller that lost the race
// got a correct answer, and an error would stall consensus instead.
//
// The existence read PROPAGATES its error rather than treating a fault as
// "no match". The read-fault rule applies to a delete guard exactly as it
// does to a conditional put's: a local fault read as "value differs" would
// leave the key on this replica while peers that read successfully removed
// it, diverging the group from an identical log.
func (e *KVEngine) handleCompareAndDelete(payload []byte) (sm.Result, error) {
	key, expected, err := protocol.DecodeCompareAndDelete(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	if err := vector.RefuseForgedKeys(key); err != nil {
		return sm.Result{Value: 1}, err
	}

	current, gerr := e.stg.Get(key)
	if gerr != nil {
		return sm.Result{Value: 1}, gerr
	}
	if current == nil || !bytes.Equal(current, expected) {
		return sm.Result{Value: protocol.ResultNotDeleted}, nil
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	prevKv := &qkv.KeyValue{Key: key, Value: current}

	if err := batch.Delete(key); err != nil {
		return sm.Result{Value: 1}, err
	}
	if len(e.indexes) > 0 {
		if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, prevKv); err != nil {
			return sm.Result{Value: 1}, err
		}
	}
	if len(e.compoundIndexes) > 0 {
		if err := RemoveCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, key, prevKv); err != nil {
			return sm.Result{Value: 1}, err
		}
	}
	if err := batch.Commit(); err != nil {
		return sm.Result{Value: 1}, err
	}

	if e.hub != nil {
		e.hub.NotifyDelete(key, &qkv.KeyValue{Key: key}, prevKv)
	}

	return sm.Result{Value: protocol.ResultDeleted}, nil
}

// handleCompareAndSwap replaces a key's value only when its stored value still
// equals expected.
//
// An absent key is NOT created — a swap moves a record between two states, and
// a record that does not exist has no first state. Use OpMVCCPutIfAbsent to
// create.
//
// The index reconciliation is a REPLACE, and it goes through the same
// UpdateIndexesBatch the unguarded put uses, passing the previous value so the
// old entries are retracted as the new ones land. Calling RemoveIndexesBatch
// first as the guarded DELETE does would retract twice — Update already does
// it from prevKv — and a second definition of "what it means to store a value"
// is exactly the drift the guard is meant to avoid.
func (e *KVEngine) handleCompareAndSwap(payload []byte) (sm.Result, error) {
	return e.compareAndSwap(payload, false)
}

// compareAndSwap is the body of a guarded swap. indexed is true for a swap in
// the form protocol.OpIndexedWrite, with the meaning it has in putKV; its
// unique check runs only once the guard has passed, so a lost swap is
// answered as one.
func (e *KVEngine) compareAndSwap(payload []byte, indexed bool) (sm.Result, error) {
	key, expected, next, err := protocol.DecodeCompareAndSwap(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	if err := vector.RefuseForgedKeys(key); err != nil {
		return sm.Result{Value: 1}, err
	}

	current, gerr := e.stg.Get(key)
	if gerr != nil {
		return sm.Result{Value: 1}, gerr
	}
	if current == nil || !bytes.Equal(current, expected) {
		return sm.Result{Value: protocol.ResultNotSwapped}, nil
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	prevKv := &qkv.KeyValue{Key: key, Value: current}
	nextKv := &qkv.KeyValue{Key: key, Value: next}

	if indexed {
		if verr := e.checkIndexedWriteUnique(batch, key, next); verr != nil {
			res, handled, herr := asAppErrResult(verr)
			if handled {
				return res, nil
			}
			return sm.Result{Value: 1}, herr
		}
	}

	if err := batch.Set(key, next); err != nil {
		return sm.Result{Value: 1}, err
	}
	if len(e.indexes) > 0 {
		if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, next, prevKv, indexed); err != nil {
			return sm.Result{Value: 1}, err
		}
	}
	if len(e.compoundIndexes) > 0 {
		if err := updateCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, key, next, prevKv, indexed); err != nil {
			return sm.Result{Value: 1}, err
		}
	}
	if err := batch.Commit(); err != nil {
		return sm.Result{Value: 1}, err
	}

	if e.hub != nil {
		e.hub.NotifyPut(key, nextKv, prevKv)
	}

	return sm.Result{Value: protocol.ResultSwapped}, nil
}

// handleSwapErasingHistory applies an OpSwapErasingHistory entry. This engine
// keeps no revisions, so once the key is accepted it is the plain swap.
func (e *KVEngine) handleSwapErasingHistory(payload []byte) (sm.Result, error) {
	res, refused, err := statemachine.SwapErasingHistoryRefusal(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	if refused {
		return res, nil
	}
	return e.handleCompareAndSwap(payload)
}

// handleTransaction applies an etcd-style compare-and-execute transaction over
// the base KV store: every compare is evaluated against current state, and the
// success or failure operation set is then applied atomically in a single
// batch. It is the file/objstore engine's counterpart to the MVCC and PebbleDB
// transaction handlers, so CompareAndSwap, PutIfAbsent, and multi-key
// conditional writes have identical semantics on every engine (go-qrdb#117).
//
// This engine keeps no MVCC revisions, so create_revision/mod_revision compares
// have nothing to compare against. They are refused with an application error
// — exactly as the PebbleDB backend refuses them — rather than silently reading
// revision 0: a client written for the MVCC engine does read-then-CAS on a
// revision, would read 0 here, compare equal, and commit, so two concurrent
// writers both "succeed" and one update is lost with no signal. The refusal is
// encoded into Result.Data (not returned as a Go error, which would stall the
// Raft apply loop for every client).
func (e *KVEngine) handleTransaction(payload []byte) (sm.Result, error) {
	txn, err := protocol.DecodeTransaction(payload)
	if err != nil {
		return sm.Result{}, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(append(statemachine.OpKeys(txn.SuccessOps), statemachine.OpKeys(txn.FailureOps)...)...); refused {
		return res, nil
	}
	// The compare side needs the identical refusal: a compare's result is
	// observable to the proposer (which branch ran) regardless of outcome,
	// so evaluating one against a reserved key would make an ordinary
	// transaction an extraction oracle over state no caller may read
	// directly (go-qrdb audit-replicated review addendum).
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.CompareKeys(txn.Compares)...); refused {
		return res, nil
	}

	// No compare may read the reserved vector namespace, checked before any
	// compare is evaluated: a Less/Greater result or a guard's held/not-held
	// bit would otherwise answer a binary-search probe against the stored
	// bytes of a key this transaction never had standing to read (go-qrdb
	// vector-replicated review, B3-residual).
	if err := vector.RefuseForgedKeys(statemachine.CompareKeys(txn.Compares)...); err != nil {
		return sm.Result{}, err
	}

	for _, dc := range txn.Compares {
		if service.CompareTarget(dc.Target) == service.CompareCreateRevision ||
			service.CompareTarget(dc.Target) == service.CompareModRevision {
			return statemachine.CapabilityResult("transaction: create_revision/mod_revision compares require an " +
				"MVCC state machine; this node runs a non-MVCC (file/objstore) backend. " +
				"Compare on value or version instead."), nil
		}
	}

	succeeded := true
	for _, dc := range txn.Compares {
		ok, cerr := e.evaluateTxnCompare(dc)
		if cerr != nil {
			// A storage read failure is a genuine, possibly non-deterministic
			// fault, NOT a compare miss: swallowing it would let one replica
			// read the key and take the failure branch while another fails the
			// read and takes the success branch — a state-machine divergence,
			// and a fail-open on absence guards. Return it to the Raft layer.
			return sm.Result{}, cerr
		}
		if !ok {
			succeeded = false
			break
		}
	}

	ops := txn.SuccessOps
	if !succeeded {
		ops = txn.FailureOps
	}

	// No operation in the selected branch may touch the reserved vector
	// namespace. Checked before anything in this set is staged, so a
	// transaction naming a forged key anywhere in it writes nothing at all
	// (go-qrdb vector-replicated review, B3).
	if err := vector.RefuseForgedKeys(statemachine.OpKeys(ops)...); err != nil {
		return sm.Result{}, err
	}

	// This engine keeps no leases. A put naming one is refused before any of
	// the set is staged: stored lease-less, it would never expire.
	if res, refused := statemachine.OpsLeaseRefusal(nil, ops); refused {
		return res, nil
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	// Pre-validate unique-index constraints for the whole selected op set
	// (read-only, delete-aware) so a violation rejects the transaction
	// atomically via a non-fatal application error — no partial writes, no
	// consensus stall — matching the MVCC and batch handlers. Read through
	// the batch so a uniqueness check sees an index write staged earlier in
	// this same batch (storage.Reader).
	// The ordered check releases only the entries a key's prior value
	// carries, read through the batch as the apply loop below reads it.
	prior := func(k []byte) ([]byte, error) { return batch.Get(k) }
	if verr := checkUniqueForOps(batch, e.indexes, e.indexFields, e.indexScopes, ops, txn.Flags, prior); verr != nil {
		if res, handled, aerr := asAppErrResult(verr); handled {
			return res, aerr
		}
		return sm.Result{}, verr
	}
	// A flagged command also checks the unique compound indexes across its
	// writes in op order, and applies them through the batch; an unflagged one
	// keeps the committed-storage check, so an existing log replays unchanged.
	orderedUnique := txn.Flags&protocol.CmdFlagOrderedUnique != 0
	if orderedUnique {
		if verr := checkCompoundUniqueBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, writesFromOps(ops), prior); verr != nil {
			if res, handled, aerr := asAppErrResult(verr); handled {
				return res, aerr
			}
			return sm.Result{}, verr
		}
	}

	// Watch notifications are collected during the batch and emitted only after
	// a successful commit, so a failed commit publishes nothing.
	type txnNotify struct {
		put    bool
		key    []byte
		kv     *qkv.KeyValue
		prevKv *qkv.KeyValue
	}
	var notifs []txnNotify

	for _, op := range ops {
		switch op.Type {
		case protocol.OpMVCCPut:
			var prevKv *qkv.KeyValue
			if len(e.indexes) > 0 || len(e.compoundIndexes) > 0 || e.hub != nil {
				// Read through the batch, not the committed store: an earlier
				// operation in this same transaction may have already written or
				// deleted this key, and index maintenance and the watch prevKv
				// must observe that (read-your-own-writes). Reading committed
				// state would leave a stale index entry after put→put on one
				// indexed key and emit an incorrect previous value.
				oldVal, gerr := batch.Get(op.Key)
				if gerr != nil {
					return sm.Result{}, gerr
				}
				if oldVal != nil {
					prevKv = &qkv.KeyValue{Key: op.Key, Value: oldVal}
				}
			}
			if err := batch.Set(op.Key, op.Value); err != nil {
				return sm.Result{}, err
			}
			if len(e.indexes) > 0 {
				if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, op.Key, op.Value, prevKv, orderedUnique); err != nil {
					return sm.Result{}, err
				}
			}
			if len(e.compoundIndexes) > 0 {
				if err := updateCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, op.Key, op.Value, prevKv, orderedUnique); err != nil {
					return sm.Result{}, err
				}
			}
			if e.hub != nil {
				notifs = append(notifs, txnNotify{put: true, key: op.Key,
					kv: &qkv.KeyValue{Key: op.Key, Value: op.Value}, prevKv: prevKv})
			}

		case protocol.OpMVCCDelete:
			var prevKv *qkv.KeyValue
			if len(e.indexes) > 0 || len(e.compoundIndexes) > 0 || e.hub != nil {
				// Read through the batch, not the committed store: an earlier
				// operation in this same transaction may have already written or
				// deleted this key, and index maintenance and the watch prevKv
				// must observe that (read-your-own-writes). Reading committed
				// state would leave a stale index entry after put→put on one
				// indexed key and emit an incorrect previous value.
				oldVal, gerr := batch.Get(op.Key)
				if gerr != nil {
					return sm.Result{}, gerr
				}
				if oldVal != nil {
					prevKv = &qkv.KeyValue{Key: op.Key, Value: oldVal}
				}
			}
			if err := batch.Delete(op.Key); err != nil {
				return sm.Result{}, err
			}
			if len(e.indexes) > 0 {
				if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, op.Key, prevKv); err != nil {
					return sm.Result{}, err
				}
			}
			if len(e.compoundIndexes) > 0 {
				if err := RemoveCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, op.Key, prevKv); err != nil {
					return sm.Result{}, err
				}
			}
			if e.hub != nil {
				notifs = append(notifs, txnNotify{put: false, key: op.Key,
					kv: &qkv.KeyValue{Key: op.Key}, prevKv: prevKv})
			}

		default:
			return sm.Result{}, &protocol.UnknownOpError{Op: op.Type}
		}
	}

	if err := batch.Commit(); err != nil {
		return sm.Result{}, err
	}

	for _, n := range notifs {
		if n.put {
			e.hub.NotifyPut(n.key, n.kv, n.prevKv)
		} else {
			e.hub.NotifyDelete(n.key, n.kv, n.prevKv)
		}
	}

	// Value carries the number of applied operations; Data[0] is the
	// succeeded flag, matching the MVCC and PebbleDB transaction result shape.
	var data [1]byte
	if succeeded {
		data[0] = 1
	}
	return sm.Result{Value: uint64(len(ops)), Data: data[:]}, nil
}

// evaluateTxnCompare evaluates one transaction compare against current
// committed KV state. It reuses decodedCompareToService + mvcc.Evaluate so a
// value or version compare decides identically to the MVCC engine;
// create/mod-revision targets are refused before this is reached. Existence is
// projected onto the non-MVCC store as version 1 (present) or 0 (absent), so a
// version compare degrades honestly and a value compare against an absent key
// matches only an equal, empty target. A storage read error is returned, never
// folded into the boolean as "absent" — see the caller for why that would
// diverge replicas.
func (e *KVEngine) evaluateTxnCompare(dc protocol.DecodedCompare) (bool, error) {
	cmp := decodedCompareToService(dc)
	current, err := e.stg.Get(dc.Key)
	if err != nil {
		return false, err
	}
	var kv *service.KeyValue
	if current != nil {
		kv = &service.KeyValue{Key: dc.Key, Value: current, Version: 1}
	}
	return mvcc.Evaluate(&cmp, kv), nil
}

// kvHandleDelete removes a key, cleans up secondary indexes atomically
// in the same batch, and emits a watch notification after commit.
func kvHandleDelete(e *KVEngine, cmd kv.Command) (sm.Result, error) {
	if res, refused := statemachine.ReservedKeyRefusal(cmd.Key); refused {
		return res, nil
	}
	if err := vector.RefuseForgedKeys(cmd.Key); err != nil {
		return sm.Result{Value: 1}, err
	}
	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	// Read previous value for index cleanup and watch notification.
	var prevKv *qkv.KeyValue
	if len(e.indexes) > 0 || e.hub != nil {
		oldVal, gerr := e.stg.Get(cmd.Key)
		if gerr != nil {
			return sm.Result{Value: 1}, gerr
		}
		if oldVal != nil {
			prevKv = &qkv.KeyValue{Key: cmd.Key, Value: oldVal}
		}
	}

	// Queue data delete.
	if err := batch.Delete(cmd.Key); err != nil {
		return sm.Result{Value: 1}, err
	}

	// Queue index removals into the SAME batch.
	if len(e.indexes) > 0 {
		if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, cmd.Key, prevKv); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	// Queue compound index removals into the SAME batch.
	if len(e.compoundIndexes) > 0 {
		if err := RemoveCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, cmd.Key, prevKv); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	// Commit atomically.
	if err := batch.Commit(); err != nil {
		return sm.Result{Value: 1}, err
	}

	// Watch notification AFTER successful commit.
	if e.hub != nil {
		kvVal := &qkv.KeyValue{Key: cmd.Key}
		e.hub.NotifyDelete(cmd.Key, kvVal, prevKv)
	}

	return sm.Result{}, nil
}

// ---------------------------------------------------------------------------
// Extended protocol handlers
// ---------------------------------------------------------------------------

// handleIndexCreate creates a storage-backed secondary index. After
// creation, all existing key-value pairs are scanned to backfill the
// index.
func (e *KVEngine) handleIndexCreate(payload []byte) (sm.Result, error) {
	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	e.indexMu.Lock()
	defer e.indexMu.Unlock()

	// Do not recreate an existing index, and do not let a different owner
	// adopt it either: a create naming an index another owner holds is
	// refused as an application error (go-qrdb#426). A same-owner create
	// asking for a different value type (see IndexCreateValueType) or a
	// different key scope rebuilds the index at the requested one instead:
	// the old terms are cleared and only the new scope is backfilled. A
	// same-owner create diverging in field or uniqueness alone is a no-op.
	valueType := IndexCreateValueType(opts)
	// A text create of the revised form (protocol.IndexCreateOptions.
	// KeyOrderRecord) records its definition in the index catalog and writes
	// it with the cleared and rebuilt entries in one storage batch, so the
	// definition and the entries commit together or not at all
	// (go-qrdb#2677). The flag covers text indexes only: a numeric create
	// carrying it applies as one without it.
	revised := opts.KeyOrderRecord && valueType != index.IndexValueTypeNumeric
	scope := ComposeIndexScope(name, opts.KeyPrefix)
	existing, exists := e.indexes[name]
	// The shard's index cap is checked against the index set the create
	// applies over, so every replica reaches the same verdict.
	if index.CreateExceedsCap(exists, len(e.indexes), opts.MaxIndexes) {
		return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil
	}
	// A new index whose entries would share a key range with one the shard
	// holds is refused before anything is written, for a command carrying
	// protocol.IndexCreateOptions.NameRanges (go-qrdb#2753).
	if !exists && opts.NameRanges {
		if other, collides := index.NameRangeCollision(name, e.indexes); collides {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, index.NameRangeConflictMessage(name, other))}, nil
		}
	}
	if exists {
		owner := e.indexOwners[name]
		if index.CheckCreateOwner(name, owner, opts.Owner) != nil {
			return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, owner)}, nil
		}
		// A key-scope difference rebuilds the index only for a command
		// carrying protocol.IndexCreateOptions.Rescope, proposed once
		// featuregate.IndexRescope is enabled: one without it (an older
		// proposer, a historical log) keeps the existing index and its
		// original scope, as every replica of the merge base does.
		// A command asking for the ordered text encoding over an index stored
		// at an older one (indexdef.TextEncodingUpgrade) rebuilds the index
		// from its records, keeping its definition (indexdef.RebuildOptions):
		// the field, uniqueness and case folding the original create chose.
		// Any other rebuild keeps an ordered index ordered
		// (indexdef.KeepTextEncoding).
		sameDefinition := e.indexValueTypes[name] == valueType && (!opts.Rescope || bytes.Equal(e.indexScopes[name], scope))
		// The first revised create over an ordered index a create without
		// the flag built rebuilds it as an upgrade does, so its definition
		// is recorded; a revised create over a recorded index of its
		// definition and encoding changes nothing.
		adopt := revised && hasDefinition(existing) && opts.KeyOrder && !opts.Numeric && !e.indexKeyOrderRecord[name]
		// The first strict create over a unique index no strict create built
		// (indexUniqueStrict), whose backfill may have skipped a duplicate,
		// does not report success over it: it rebuilds it as an upgrade
		// does, so the duplicate refusal below reads the records and refuses
		// on a duplicate, leaving the index as it was, and the rebuild
		// records the flag and marks the index. The uniqueness is the
		// retained definition's (indexdef.RebuildOptions), not the command's.
		tighten := revised && hasDefinition(existing) && opts.KeyOrder && !opts.Numeric && opts.UniqueStrict &&
			definitionUnique(definitionOf(existing)) && !e.indexUniqueStrict[name]
		if sameDefinition && !adopt && !tighten && !indexdef.TextEncodingUpgrade(existing, hasDefinition(existing), opts) {
			return sm.Result{}, nil
		}
		// What follows clears the entries under the name, and with them those
		// of any index sharing its key range: a command carrying
		// protocol.IndexCreateOptions.NameRangesRebuild is refused here
		// instead (go-qrdb#2825).
		if opts.NameRangesRebuild {
			if reason, refused := e.rebuildClearsOther(name); refused {
				return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, reason)}, nil
			}
		}
		if sameDefinition {
			fieldName = e.indexFields[name]
			opts = indexdef.RebuildOptions(definitionOf(existing), opts)
			scope = e.indexScopes[name]
		} else {
			opts = indexdef.KeepTextEncoding(existing, true, opts)
		}
		// A rebuild of an ordered text index the revised form recorded keeps
		// that form whatever the command carries -- a create without the
		// flag that predates it can commit after it, as a delayed rescope
		// does -- so its catalog record is rewritten with its entries rather
		// than left describing a definition the index no longer has.
		if !revised && e.indexKeyOrderRecord[name] && opts.KeyOrder && valueType != index.IndexValueTypeNumeric {
			opts.KeyOrderRecord = true
			revised = true
		}
		// A rebuild of a unique index a strict create built keeps it strict
		// the same way: a command without UniqueStrict (one proposed before
		// featuregate.IndexUniqueStrict was enabled) can commit after the
		// strict create, and the rebuilt index keeps the mark and the
		// catalog record carries it.
		if e.indexUniqueStrict[name] && !opts.UniqueStrict && opts.Unique && opts.KeyOrder && valueType != index.IndexValueTypeNumeric {
			opts.KeyOrderRecord = true
			opts.UniqueStrict = true
			revised = true
		}
		if opts.Rescope && opts.Unique && !bytes.Equal(e.indexScopes[name], scope) {
			check := NewUniqueScopeCheck(fieldName, scope, UniqueCheckConfig(indexConfigFor(name, opts), valueType, opts))
			conflict, err := check.ScanConflict(e.scanAllKVs)
			if err != nil {
				return sm.Result{Value: 1}, err
			}
			if conflict {
				return RescopeConflictResult(name), nil
			}
		}
	}
	// The service proposes UniqueStrict for every text create once the
	// feature is enabled, since the uniqueness a same-owner re-create applies
	// is the retained definition's (indexdef.RebuildOptions), not the
	// request's. A create whose applied definition is not unique has no
	// uniqueness to check, so it applies as one without the flag.
	if !opts.Unique {
		opts.UniqueStrict = false
	}
	if revised {
		if refusal, refused, err := e.revisedUniqueDuplicates(name, fieldName, scope, valueType, opts); err != nil || refused {
			return refusal, err
		}
	}
	// A revised create keeps the existing index open and published until
	// its batch commits, so a failed write leaves it as it was.
	if exists && !revised {
		if err := existing.Close(); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	idx, idxErr := e.openIndex(name, opts)
	if idxErr != nil {
		return sm.Result{Value: 1}, idxErr
	}

	// commitErr is a failed revised commit storage applied anyway: the new
	// definition is installed, and the error still stops the apply.
	var commitErr error
	if revised {
		// The new definition is installed only once storage holds its batch,
		// and any error stops the apply. A failure before the commit wrote
		// nothing and leaves the previous index, its definition and its
		// catalog mark published. A failed commit is resolved from storage
		// (writeRevisedIndex): a batch storage kept anyway (a sync failing
		// after the write applied) installs the new definition with the
		// error, one storage refused leaves the previous one, and one whose
		// outcome cannot be read puts the engine in the refusing state
		// (restoreErr) until it is opened again, so no definition is served
		// over entries written under another.
		applied, err := e.writeRevisedIndex(idx, name, fieldName, scope, opts)
		if !applied {
			_ = idx.Close()
			var unknown *revisedCommitError
			if errors.As(err, &unknown) {
				e.restoreErr = err
			}
			return sm.Result{Value: 1}, err
		}
		commitErr = err
		if exists {
			_ = existing.Close()
		}
		e.indexKeyOrderRecord[name] = true
		if kvUniqueStrictBuild(opts) {
			e.indexUniqueStrict[name] = true
		} else {
			delete(e.indexUniqueStrict, name)
		}
		e.markClearedRange(name)
	} else {
		// Entries already stored under the name -- left by a create applied
		// again over storage that outlived the in-memory index, possibly in
		// an older term encoding -- are cleared before the backfill rebuilds
		// them. A rebuild that leaves the revised form (a numeric re-create
		// of an index it recorded) removes the catalog record in the batch
		// that clears the entries, so no failure leaves a record describing
		// entries already erased.
		e.markClearedRange(name)
		if kept, err := e.clearForRebuild(idx, name); err != nil {
			// The failed create leaves the index it replaces published, and
			// a clear storage may have applied anyway (a sync failing after
			// the write applied) took that index's entries: its pages are
			// refused until a create rebuilds it, unless storage provably
			// kept them (#2625, Codex P1 kv_engine.go:1231).
			_ = idx.Close()
			if exists && !kept {
				e.markClearedIndex(name, clearedIndex{idx: existing, created: name})
			}
			return sm.Result{Value: 1}, err
		}
		delete(e.indexUniqueStrict, name)
	}

	// The index is rebuilt from the records: a mark on the one it replaces
	// does not hold for it.
	delete(e.clearedIndexes, name)
	e.indexes[name] = idx
	e.indexFields[name] = fieldName
	e.indexScopes[name] = scope
	e.indexOwners[name] = opts.Owner
	e.indexValueTypes[name] = valueType

	// Backfill the index with the existing data INSIDE its scope. An unscoped
	// backfill would seed the new index with every matching key in the state
	// machine, other databases' and other tenants' included (go-qrdb#410).
	// A revised create backfilled in its batch above.
	//
	// The backfill logs and skips a scan or entry it cannot write, so an
	// incomplete one leaves the index marked (clearedIndexes) and its pages
	// refused until a create rebuilds it whole (#2625, Codex P1
	// kv_engine.go:1247).
	if !revised && !backfillIndexComplete(e.scanAllKVs, idx, fieldName, scope) {
		e.markClearedIndex(name, clearedIndex{idx: idx, created: name, why: incompleteBackfill})
	}
	if commitErr != nil {
		return sm.Result{Value: 1}, commitErr
	}

	return sm.Result{}, nil
}

// revisedUniqueDuplicates refuses a unique text create of the revised form
// when the records in its scope hold a value twice and the create carries
// protocol.IndexCreateOptions.KeyOrderUnique or
// protocol.IndexCreateOptions.UniqueStrict (go-qrdb#2677): the strict
// backfill would otherwise commit a unique index that does not index a
// record in its scope, with its catalog record. The refusal is an
// application conflict, answered before anything is cleared or written, so
// the create leaves the index set and the catalog as they were. A create
// with neither flag -- every revised create of the release that introduced
// KeyOrderRecord -- reports false, and its backfill skips the second record
// of a duplicated value as that release does (go-qrdb#2752). Any other
// create reports false.
func (e *KVEngine) revisedUniqueDuplicates(name, fieldName string, scope []byte, valueType index.IndexValueType, opts protocol.IndexCreateOptions) (sm.Result, bool, error) {
	if !opts.Unique || (!opts.KeyOrderUnique && !opts.UniqueStrict) {
		return sm.Result{}, false, nil
	}
	check := NewUniqueScopeCheck(fieldName, scope, UniqueCheckConfig(indexConfigFor(name, opts), valueType, opts))
	conflict, err := check.ScanConflict(e.scanAllKVs)
	if err != nil {
		return sm.Result{Value: 1}, false, err
	}
	if !conflict {
		return sm.Result{}, false, nil
	}
	return sm.Result{Data: indexdef.UniqueConflict(name)}, true, nil
}

// openIndex builds the secondary index a create command defines over this
// engine's storage. It does not clear, backfill or publish the index. The
// apply path (handleIndexCreate) and the restore path (restoreIndexes) both
// build through it, so an index restored on open is configured exactly as
// the create configured it.
func (e *KVEngine) openIndex(name string, opts protocol.IndexCreateOptions) (*index.StoragePebbleIndex, error) {
	// The configuration MVCCEngine opens the index with too; the duplicate
	// checks ahead of a strict create's backfill read the records through
	// it (UniqueCheckConfig), so they compare values as the index's unique
	// constraint does.
	cfg := indexConfigFor(name, opts)
	log := e.logger
	if log == nil {
		log = defaultLogger()
	}
	return index.NewStoragePebbleIndex(e.stg, cfg, log)
}

// restoreIndexes opens and publishes each index the committed index catalog
// records: the text indexes creates of the revised form built
// (writeRevisedIndex). Each record is the payload of the create that wrote
// it; the index is built through openIndex but neither cleared nor
// backfilled, since its entries were written in the batch that wrote the
// record. An index of the same name already published is replaced.
func (e *KVEngine) restoreIndexes() error {
	start, end := index.CatalogRange()
	it := e.stg.NewIterator(&storage.IteratorOptions{LowerBound: start, UpperBound: end})
	type restored struct {
		name, fieldName string
		opts            protocol.IndexCreateOptions
	}
	var defs []restored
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
	for _, d := range defs {
		idx, err := e.openIndex(d.name, d.opts)
		if err != nil {
			return err
		}
		if old, held := e.indexes[d.name]; held {
			_ = old.Close()
		}
		e.indexes[d.name] = idx
		e.indexFields[d.name] = d.fieldName
		e.indexScopes[d.name] = ComposeIndexScope(d.name, d.opts.KeyPrefix)
		e.indexOwners[d.name] = d.opts.Owner
		e.indexValueTypes[d.name] = IndexCreateValueType(d.opts)
		e.indexKeyOrderRecord[d.name] = true
		if kvUniqueStrictBuild(d.opts) {
			e.indexUniqueStrict[d.name] = true
		} else {
			delete(e.indexUniqueStrict, d.name)
		}
	}
	return nil
}

// kvUniqueStrictBuild reports whether a revised create applied with opts --
// or the catalog record it wrote, read back by restoreIndexes -- built a
// unique text index with UniqueStrict set at the value-ordered encoding, so
// its backfill skipped no entry (writeRevisedIndex). The opts are the ones
// the create applied, after indexdef.RebuildOptions and KeepTextEncoding,
// so KeyOrder is the encoding the index is built at.
func kvUniqueStrictBuild(opts protocol.IndexCreateOptions) bool {
	return opts.KeyOrderRecord && opts.Unique && kvStrictBackfill(opts) && IndexCreateValueType(opts) != index.IndexValueTypeNumeric
}

// kvStrictBackfill reports whether writeRevisedIndex fails its backfill on
// a unique conflict rather than skip the entry: only a create carrying
// UniqueStrict that builds the value-ordered encoding (KeyOrder). A revised
// create at the legacy text encoding can meet a conflict the normalized
// duplicate check does not see (two values whose legacy entries collide),
// so it skips the entry as the release before the flag does, and the index
// is not marked strict.
func kvStrictBackfill(opts protocol.IndexCreateOptions) bool {
	return opts.UniqueStrict && opts.KeyOrder
}

// writeRevisedIndex builds idx, the index a text create of the revised form
// (protocol.IndexCreateOptions.KeyOrderRecord) defines, in one storage
// batch: the entries stored under the name are cleared, the records in
// scope are backfilled, and the definition applied -- name, field and
// options, as protocol.DecodeIndexCreateOpts reads them -- is recorded in
// the index catalog (index.CatalogKey). The batch commits all three or
// none (go-qrdb#2677).
//
// applied reports whether storage holds the batch, so the caller publishes
// idx exactly when it is true (handleIndexCreate). A record, catalog read,
// scan or insert failure is returned before anything is written, with
// applied false. A commit failure is resolved by reading the catalog record
// back (revisedCommitOutcome) once any commit storage left pending is settled:
// a settled commit applied all of the batch or none of it (storage.Batch), so
// the record tells which.
func (e *KVEngine) writeRevisedIndex(idx *index.StoragePebbleIndex, name, fieldName string, scope []byte, opts protocol.IndexCreateOptions) (applied bool, err error) {
	record, err := indexdef.Record(name, fieldName, opts)
	if err != nil {
		return false, err
	}
	prior, err := e.stg.Get(index.CatalogKey(name))
	if err != nil {
		return false, err
	}
	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()
	if err := idx.ClearBatch(batch); err != nil {
		return false, err
	}
	if err := backfillIndexInBatchStrict(batch, e.scanAllKVs, idx, fieldName, scope, kvStrictBackfill(opts)); err != nil {
		return false, err
	}
	if err := batch.Set(index.CatalogKey(name), record); err != nil {
		return false, err
	}
	if err := batch.Commit(); err != nil {
		return e.revisedCommitOutcome(name, record, prior, err)
	}
	return true, nil
}

// settlePending settles a commit the engine's storage left pending, when the
// storage can have one (storage.PendingSettler); for any other storage, whose
// failed commit applied nothing, it does nothing.
func (e *KVEngine) settlePending() error {
	if s, ok := e.stg.(storage.PendingSettler); ok {
		return s.SettlePending()
	}
	return nil
}

// revisedCommitOutcome resolves a failed commit of a revised create's batch
// for name from the catalog record storage holds afterwards: record, the one
// the batch wrote, means storage kept the batch (applied, with commitErr);
// prior, the one it held before, means storage refused it (not applied, with
// commitErr). When the record cannot be read, or the two records are the same
// so the read cannot tell, the outcome is unknown and a *revisedCommitError is
// returned, not applied: the engine refuses until it is opened again.
//
// A journaled storage (storage.PendingSettler: the file and object-store
// engines) can fail a commit after its journal is durable and finish it on
// its next write, so the record read straight after the failure can be the
// prior one while the batch still lands. The pending commit is settled before
// the read, so the record read is the one every later operation sees; a
// settle that fails leaves the outcome unknown (go-qrdb#2702).
func (e *KVEngine) revisedCommitOutcome(name string, record, prior []byte, commitErr error) (bool, error) {
	if err := e.settlePending(); err != nil {
		return false, &revisedCommitError{name: name, err: errors.Join(commitErr, err)}
	}
	held, err := e.stg.Get(index.CatalogKey(name))
	switch {
	case err != nil:
		return false, &revisedCommitError{name: name, err: errors.Join(commitErr, err)}
	case bytes.Equal(record, prior):
		return false, &revisedCommitError{name: name, err: commitErr}
	case bytes.Equal(held, record):
		return true, commitErr
	case bytes.Equal(held, prior):
		return false, commitErr
	default:
		return false, &revisedCommitError{name: name, err: commitErr}
	}
}

// revisedCommitError is a failed commit of a revised create's batch whose
// outcome storage could not tell (revisedCommitOutcome): storage may or may
// not hold the definition and entries the batch wrote, so the KV engine that
// reports it refuses every later write and index read until it is opened
// again over the storage.
type revisedCommitError struct {
	name string
	err  error
	// drop marks the commit of a drop (dropIndexEntries): storage may or
	// may not still hold the index's definition and entries.
	drop bool
}

func (e *revisedCommitError) Error() string {
	if e.drop {
		return fmt.Sprintf("engine: the commit of index %q's drop failed and storage may still hold the index; the engine refuses until it is opened again: %v", e.name, e.err)
	}
	return fmt.Sprintf("engine: the commit of index %q's revised definition failed and storage may hold it; the engine refuses until it is opened again: %v", e.name, e.err)
}

func (e *revisedCommitError) Unwrap() error { return e.err }

// clearForRebuild clears the entries stored under the name of idx, which a
// create without the revised form rebuilds. When the index it replaces was
// recorded in the index catalog (indexKeyOrderRecord), the record is deleted
// in the same storage batch as the entries, so the catalog never holds a
// definition whose entries were erased, nor loses one whose entries remain;
// the mark is dropped only once the batch commits.
//
// A failure reports whether storage provably kept the entries (kept): a
// failure before the batch commits wrote nothing, and a failed commit is
// resolved from the catalog record storage holds once any commit it left
// pending is settled -- the batch applies whole or not at all, so a record
// still held means the entries are too. A clear without the record, a
// failed commit whose record is gone, and one whose outcome cannot be read
// report kept false: the entries may be gone.
func (e *KVEngine) clearForRebuild(idx *index.StoragePebbleIndex, name string) (kept bool, err error) {
	if !e.indexKeyOrderRecord[name] {
		return false, idx.Clear()
	}
	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()
	if err := idx.ClearBatch(batch); err != nil {
		return true, err
	}
	if err := batch.Delete(index.CatalogKey(name)); err != nil {
		return true, err
	}
	if err := batch.Commit(); err != nil {
		// A journaled storage can still land the batch (settlePending): the
		// mark follows the record storage holds once that is settled.
		if e.settlePending() != nil {
			return false, err
		}
		held, getErr := e.stg.Get(index.CatalogKey(name))
		if getErr != nil {
			return false, err
		}
		if held == nil {
			delete(e.indexKeyOrderRecord, name)
			return false, err
		}
		return true, err
	}
	delete(e.indexKeyOrderRecord, name)
	return false, nil
}

// handleIndexDrop removes a secondary index by name.
func (e *KVEngine) handleIndexDrop(payload []byte) (sm.Result, error) {
	name, dropOpts, err := protocol.DecodeIndexDropOpts(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}

	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	idx, exists := e.indexes[name]
	if !exists {
		return sm.Result{}, nil
	}
	// An owner-checked drop removes only its caller's index (go-qrdb#426).
	if owner := e.indexOwners[name]; index.CheckDropOwner(name, owner, dropOpts.CheckOwner, dropOpts.Owner) != nil {
		return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, owner)}, nil
	}

	// The entries go in one storage batch with the catalog record a create
	// of the revised form wrote, so a later create of the name never meets a
	// stale definition. A failure storage did not apply keeps the index, its
	// record and its entries; one whose outcome cannot be read puts the
	// engine in the refusing state (restoreErr) until it is opened again, so
	// no read or write is served by a definition storage may have dropped.
	// A failed commit storage applied anyway drops the index, and the error
	// still stops the apply.
	applied, err := e.dropIndexEntries(name, idx)
	if !applied {
		var unknown *revisedCommitError
		if errors.As(err, &unknown) {
			e.restoreErr = err
		}
		return sm.Result{Value: 1}, err
	}
	_ = idx.Close()
	delete(e.clearedIndexes, name)
	delete(e.indexes, name)
	delete(e.indexFields, name)
	delete(e.indexScopes, name)
	delete(e.indexOwners, name)
	delete(e.indexValueTypes, name)
	delete(e.indexKeyOrderRecord, name)
	delete(e.indexUniqueStrict, name)
	if err != nil {
		return sm.Result{Value: 1}, err
	}

	return sm.Result{}, nil
}

// handleBatch executes multiple put/delete operations and their index
// updates atomically in a single batch, then emits watch notifications
// after successful commit.
func (e *KVEngine) handleBatch(payload []byte) (sm.Result, error) {
	ops, err := protocol.DecodeBatch(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	return e.applyBatchOps(ops)
}

// handleDeleteRange applies protocol.OpDeleteRange: it deletes every key in
// [start, end) -- through the end of the keyspace when end is empty -- that
// listKeys would report, as a batch of OpFSMDelete naming exactly those keys
// would. It goes through applyBatchOps rather than a storage range tombstone
// so a range delete keeps every guarantee a delete has: a reserved start
// refuses, secondary-index entries are removed, and watchers see one delete
// event per key. The vector engine's records sort among client keys but are
// not client data, so a range over them leaves them in place, as
// PebbleStateMachine's does.
func (e *KVEngine) handleDeleteRange(payload []byte) (sm.Result, error) {
	start, end, err := statemachine.DecodeDeleteRange(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}
	if res, refused := statemachine.ReservedKeyRefusal(start); refused {
		return res, nil
	}
	iter := e.stg.NewIterator(&storage.IteratorOptions{
		LowerBound: start,
		UpperBound: end,
		OnlyKeys:   true,
	})
	var keys [][]byte
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if vector.IsForgedKey(iter.Key()) {
			continue
		}
		keys = append(keys, append([]byte(nil), iter.Key()...))
	}
	iterErr := iter.Error()
	_ = iter.Close()
	if iterErr != nil {
		return sm.Result{Value: 1}, iterErr
	}
	return e.applyBatchOps(deleteRangeOps(protocol.OpFSMDelete, keys))
}

// applyBatchOps applies a decoded operation set and its index updates
// atomically in one storage batch, then emits watch notifications after the
// commit. It is the single body behind OpBatch and OpDeleteRange.
func (e *KVEngine) applyBatchOps(ops []protocol.DecodedOp) (sm.Result, error) {
	if res, refused := statemachine.ReservedKeyRefusal(statemachine.OpKeys(ops)...); refused {
		return res, nil
	}
	// No operation in the batch may touch the reserved vector namespace,
	// checked before anything in it is staged (go-qrdb vector-replicated
	// review, B3).
	if err := vector.RefuseForgedKeys(statemachine.OpKeys(ops)...); err != nil {
		return sm.Result{Value: 1}, err
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	// Collect previous values for index cleanup and watch notification. Each
	// is read through the batch, so an op that follows an earlier write to the
	// same key in this batch sees that write as its previous value and
	// retracts its index entries, not the value committed before the batch.
	type opMeta struct {
		prevKv *qkv.KeyValue
	}
	metas := make([]opMeta, len(ops))

	for i, op := range ops {
		switch op.Type {
		case protocol.OpFSMPut:
			if len(e.indexes) > 0 || e.hub != nil {
				oldVal, gerr := batch.Get(op.Key)
				if gerr != nil {
					_ = batch.Rollback()
					return sm.Result{Value: 1}, gerr
				}
				if oldVal != nil {
					metas[i].prevKv = &qkv.KeyValue{Key: op.Key, Value: oldVal}
				}
			}
			if bErr := batch.Set(op.Key, op.Value); bErr != nil {
				_ = batch.Rollback()
				return sm.Result{Value: 1}, bErr
			}
			if len(e.indexes) > 0 {
				if bErr := UpdateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, op.Key, op.Value, metas[i].prevKv); bErr != nil {
					_ = batch.Rollback()
					return sm.Result{Value: 1}, bErr
				}
			}
			if len(e.compoundIndexes) > 0 {
				if bErr := UpdateCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, op.Key, op.Value, metas[i].prevKv); bErr != nil {
					_ = batch.Rollback()
					return sm.Result{Value: 1}, bErr
				}
			}
		case protocol.OpFSMDelete:
			if len(e.indexes) > 0 || len(e.compoundIndexes) > 0 || e.hub != nil {
				oldVal, gerr := batch.Get(op.Key)
				if gerr != nil {
					_ = batch.Rollback()
					return sm.Result{Value: 1}, gerr
				}
				if oldVal != nil {
					metas[i].prevKv = &qkv.KeyValue{Key: op.Key, Value: oldVal}
				}
			}
			if bErr := batch.Delete(op.Key); bErr != nil {
				_ = batch.Rollback()
				return sm.Result{Value: 1}, bErr
			}
			if len(e.indexes) > 0 {
				if bErr := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, op.Key, metas[i].prevKv); bErr != nil {
					_ = batch.Rollback()
					return sm.Result{Value: 1}, bErr
				}
			}
			if len(e.compoundIndexes) > 0 {
				if bErr := RemoveCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, op.Key, metas[i].prevKv); bErr != nil {
					_ = batch.Rollback()
					return sm.Result{Value: 1}, bErr
				}
			}
		default:
			_ = batch.Rollback()
			return sm.Result{Value: 1}, &UnsupportedOperationError{Op: op.Type}
		}
	}

	if err := batch.Commit(); err != nil {
		return sm.Result{Value: 1}, err
	}

	// Watch notifications AFTER successful commit.
	for i, op := range ops {
		if e.hub == nil {
			break
		}
		switch op.Type {
		case protocol.OpFSMPut:
			kvVal := &qkv.KeyValue{Key: op.Key, Value: op.Value}
			e.hub.NotifyPut(op.Key, kvVal, metas[i].prevKv)
		case protocol.OpFSMDelete:
			kvVal := &qkv.KeyValue{Key: op.Key}
			e.hub.NotifyDelete(op.Key, kvVal, metas[i].prevKv)
		}
	}

	return sm.Result{Value: uint64(len(ops))}, nil
}

// ---------------------------------------------------------------------------
// Entity registration
// ---------------------------------------------------------------------------

// RegisterEntityType creates storage-backed indexes for the given entity
// type and backfills them from existing data matching the entity prefix.
// Each EntityIndex definition results in a StoragePebbleIndex. When a
// database namespace is configured via WithKVDatabase, index names are
// prefixed as "{database}.{entityType}.{FieldName}"; otherwise they use
// the legacy "{entityType}.{FieldName}" format for backward compatibility.
// All indexes are maintained atomically during Put/Delete via batch
// operations.
//
// Registration is all-or-nothing: when an index cannot be created or its
// backfill cannot write an entry (a unique violation among existing records
// or a storage write failure), every index this call added is cleared and
// unregistered, the entity type's index list is left unchanged, and the
// error is returned. A retry after the cause is removed builds the indexes
// again. Indexes registered by an earlier call are kept.
func (e *KVEngine) RegisterEntityType(entityType string, indexes []EntityIndex) (retErr error) {
	// Held to the end, past the rollback deferred below.
	e.indexMu.Lock()
	defer e.indexMu.Unlock()
	if e.restoreErr != nil {
		return e.restoreErr
	}
	log := e.logger
	if log == nil {
		log = defaultLogger()
	}

	// Indexes this call added, so a failure part-way through rolls back
	// every one of them and registration stays all-or-nothing.
	var addedSingle, addedCompound []string
	defer func() {
		if retErr == nil {
			return
		}
		for _, name := range addedSingle {
			retErr = errors.Join(retErr, e.unregisterIndex(name))
		}
		for _, name := range addedCompound {
			retErr = errors.Join(retErr, e.unregisterCompoundIndex(name))
		}
	}()

	for _, def := range indexes {
		// Compound indexes: multi-field.
		if def.IsCompound() {
			added, err := e.registerCompoundIndex(entityType, def, log)
			if err != nil {
				return err
			}
			if added != "" {
				addedCompound = append(addedCompound, added)
			}
			continue
		}

		// Single-field indexes.
		idxName := e.buildIndexName(entityType, def.FieldName)

		// Skip if already registered.
		if _, exists := e.indexes[idxName]; exists {
			continue
		}

		idxType := index.IndexTypeNormal
		if def.Unique {
			idxType = index.IndexTypeUnique
		}

		// An entity index covers exactly the entity type's keyspace,
		// "{entityType}/", which is also the prefix its backfill scans below.
		// Declaring it here is what makes the guarantee filterIndexes gives
		// the DAO path hold on the Raft apply path too (go-qrdb#410).
		entityScope := entityType + "/"

		cfg := index.IndexConfig{
			Name:          idxName,
			Type:          idxType,
			Unique:        def.Unique,
			Sparse:        def.Sparse,
			CaseSensitive: def.CaseSensitive,
			KeyPrefix:     entityScope,
			// The registration clears and backfills the index from the
			// stored records below, so its text entries are written in value
			// order like every index built now: a lookup of "a" never
			// matches "a:b" and range bounds fall in value order
			// (go-qrdb#2601). The index is local to this engine, built and
			// read here only, so no other member has to read the encoding.
			TextEncoding: index.TextEncodingVersion,
		}

		idx, err := index.NewStoragePebbleIndex(e.stg, cfg, log)
		if err != nil {
			return err
		}

		e.indexes[idxName] = idx
		e.indexFields[idxName] = def.JSONFieldName
		e.indexScopes[idxName] = ComposeIndexScope(idxName, entityScope)
		addedSingle = append(addedSingle, idxName)

		// A newly registered index is rebuilt from the stored records only.
		delete(e.clearedIndexes, idxName)
		e.markClearedRange(idxName)
		if cErr := idx.Clear(); cErr != nil {
			return fmt.Errorf("register index %s: clear: %w", idxName, cErr)
		}

		// Backfill from existing keys matching the entity prefix.
		prefix := []byte(entityScope)
		if bErr := BackfillIndexWithPrefix(e.stg, idx, def.JSONFieldName, prefix); bErr != nil {
			return fmt.Errorf("register index %s: %w", idxName, bErr)
		}
	}

	e.entityIndexes[entityType] = indexes
	return nil
}

// registerCompoundIndex creates and registers a compound (multi-field) index.
func (e *KVEngine) registerCompoundIndex(entityType string, def EntityIndex, log *logger.Logger) (string, error) {
	idxName := e.buildCompoundIndexName(entityType, def.FieldNames)

	// Skip if already registered.
	if _, exists := e.compoundIndexes[idxName]; exists {
		return "", nil
	}

	idxType := index.IndexTypeNormal
	if def.Unique {
		idxType = index.IndexTypeUnique
	}

	// A compound entity index covers the entity type's keyspace, the same
	// prefix its backfill scans below (go-qrdb#410).
	entityScope := entityType + "/"

	cfg := index.IndexConfig{
		Name:          idxName,
		Type:          idxType,
		FieldNames:    def.FieldNames,
		Unique:        def.Unique,
		Sparse:        def.Sparse,
		CaseSensitive: def.CaseSensitive,
		KeyPrefix:     entityScope,
	}

	idx, err := index.NewCompoundIndex(e.stg, cfg, log)
	if err != nil {
		return "", err
	}

	e.compoundIndexes[idxName] = idx
	e.compoundIndexFields[idxName] = def.JSONFieldNames
	e.compoundIndexScopes[idxName] = ComposeIndexScope(idxName, entityScope)

	// A newly registered index is rebuilt from the stored records only.
	e.markCompoundClearedRange(idxName)
	if cErr := idx.Clear(); cErr != nil {
		cErr = fmt.Errorf("register compound index %s: clear: %w", idxName, cErr)
		return "", errors.Join(cErr, e.unregisterCompoundIndex(idxName))
	}

	// Backfill from existing data. On failure the index is cleared and
	// unregistered, so a retry builds it again instead of keeping an
	// incomplete index behind the "already registered" skip above.
	prefix := []byte(entityScope)
	if bErr := BackfillCompoundIndexWithPrefix(e.stg, idx, def.JSONFieldNames, prefix); bErr != nil {
		bErr = fmt.Errorf("register compound index %s: %w", idxName, bErr)
		return "", errors.Join(bErr, e.unregisterCompoundIndex(idxName))
	}

	return idxName, nil
}

// unregisterIndex clears the single-field index idxName and removes it from
// the engine's index maps. It is the rollback of a failed registration.
func (e *KVEngine) unregisterIndex(idxName string) error {
	idx, ok := e.indexes[idxName]
	if !ok {
		return nil
	}
	e.markClearedRange(idxName)
	err := idx.Clear()
	delete(e.clearedIndexes, idxName)
	delete(e.indexes, idxName)
	delete(e.indexFields, idxName)
	delete(e.indexScopes, idxName)
	return err
}

// unregisterCompoundIndex clears the compound index idxName and removes it
// from the engine's compound index maps. It is the rollback of a failed
// registration.
func (e *KVEngine) unregisterCompoundIndex(idxName string) error {
	idx, ok := e.compoundIndexes[idxName]
	if !ok {
		return nil
	}
	e.markCompoundClearedRange(idxName)
	err := idx.Clear()
	delete(e.compoundIndexes, idxName)
	delete(e.compoundIndexFields, idxName)
	delete(e.compoundIndexScopes, idxName)
	return err
}

// buildCompoundIndexName constructs the index name for a compound index
// by joining field names with underscores.
func (e *KVEngine) buildCompoundIndexName(entityType string, fieldNames []string) string {
	joined := fieldNames[0]
	for _, f := range fieldNames[1:] {
		joined += "_" + f
	}
	if e.database != "" {
		return e.database + "." + entityType + "." + joined
	}
	return entityType + "." + joined
}

// buildIndexName constructs the storage index name for an entity type field.
// When the engine has a database namespace configured, the name is prefixed
// as "{database}.{entityType}.{fieldName}" for per-database index isolation.
// Without a database prefix the legacy format "{entityType}.{fieldName}" is
// used for backward compatibility.
func (e *KVEngine) buildIndexName(entityType, fieldName string) string {
	if e.database != "" {
		return e.database + "." + entityType + "." + fieldName
	}
	return entityType + "." + fieldName
}

// defaultLogger creates a minimal logger for index operations when no
// logger has been configured via WithKVLogger.
func defaultLogger() *logger.Logger {
	log, err := logger.New(logger.LogConfig{
		Level:  "error",
		Format: "json",
		Output: "stderr",
	})
	if err != nil {
		// LogConfig with known-valid values cannot fail validation.
		panic("engine: failed to create default logger: " + err.Error())
	}
	return log
}

// ---------------------------------------------------------------------------
// Standalone helpers (for embedded use without Raft)
// ---------------------------------------------------------------------------

// PutWithIndexes atomically writes a key/value to storage and updates every
// index whose key scope covers the key.
//
// It selects indexes by SCOPE, the same rule the Raft apply path uses
// (handleKVPut -> UpdateIndexesBatch), and never by parsing the key. It used
// to take the key's FIRST path segment as its entity type and keep only
// indexes NAMED "{entityType}." -- which a namespaced key defeats: under a
// tenant namespace "acme/workitem/1" read as entity type "acme", and the
// tenant's "acme/workitem.State" index was never maintained (go-qrdb#40). A
// scope is declared at registration and composed with the namespace the index
// name carries, so it holds for a bare, a per-tenant and a per-(tenant,
// database) key alike, with nothing about the layout assumed here.
//
// It is the standalone helper (the embedded store's write, sdk.NewEmbeddedKVStore)
// and has no log to replay, so it maintains the indexes in order: an overwrite
// whose new value is not a JSON object, or carries none of an index's fields,
// removes the previous value's entries, so a unique value the record held is
// released. The replicated plain put (handleKVPut, the MVCC put) keeps the
// exported updaters' merge-base semantics, where such an overwrite leaves the
// old entries, so existing logs replay unchanged.
func (e *KVEngine) PutWithIndexes(key, value []byte) error {
	if e.restoreErr != nil {
		return e.restoreErr
	}
	// A fault reading the previous value is returned, not taken for "no
	// previous value": that would write the key without retracting the
	// previous value's index entries, leaving them pointing at a value that no
	// longer carries those fields. Absence (nil, nil) is "no previous value".
	prevVal, err := e.stg.Get(key)
	if err != nil {
		return err
	}
	var prevKv *qkv.KeyValue
	if prevVal != nil {
		prevKv = &qkv.KeyValue{Key: key, Value: prevVal}
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	if err := batch.Set(key, value); err != nil {
		return err
	}
	if err := updateIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, value, prevKv, true); err != nil {
		return err
	}
	if err := updateCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, key, value, prevKv, true); err != nil {
		return err
	}
	return batch.Commit()
}

// DeleteWithIndexes atomically removes a key and its entries from every index
// whose key scope covers it; see PutWithIndexes for why the selection is by
// scope.
func (e *KVEngine) DeleteWithIndexes(key []byte) error {
	if e.restoreErr != nil {
		return e.restoreErr
	}
	// As in PutWithIndexes, a read fault is returned rather than taken for
	// absence, which would delete the key and leave its index entries behind.
	prevVal, err := e.stg.Get(key)
	if err != nil {
		return err
	}
	var prevKv *qkv.KeyValue
	if prevVal != nil {
		prevKv = &qkv.KeyValue{Key: key, Value: prevVal}
	}

	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()

	if err := batch.Delete(key); err != nil {
		return err
	}
	if err := RemoveIndexesBatch(batch, e.indexes, e.indexFields, e.indexScopes, key, prevKv); err != nil {
		return err
	}
	if err := RemoveCompoundIndexesBatch(batch, e.compoundIndexes, e.compoundIndexFields, e.compoundIndexScopes, key, prevKv); err != nil {
		return err
	}
	return batch.Commit()
}

// ---------------------------------------------------------------------------
// Lookup helpers
// ---------------------------------------------------------------------------

// lookupKey performs a point lookup by key.
// lookupKey answers not-found for a key in the reserved 0x00 namespace
// rather than reading it: this engine's storage is raw, with no key
// transform of its own (unlike MVCCEngine's metadata-prefixed Get), so a
// caller naming a reserved key precisely would otherwise read it directly
// (go-qrdb audit-replicated review, B2/N5).
func (e *KVEngine) lookupKey(key []byte) (interface{}, error) {
	if statemachine.IsReservedKey(key) {
		return nil, nil
	}
	// The internal-key discovery guard (pkg/service) keeps a "__vec:" key out
	// of bulk enumeration, but documents itself as NOT stopping a caller that
	// already knows the key from reading it with Get. For most reserved
	// namespaces that is an accepted, measured gap; for vector it is closed
	// here, because an exact-key Get of a predictable, sequential vector key
	// (vector.VectorKey(ns, id) for small, guessable id) would otherwise hand
	// a caller a raw embedding through the ordinary user-facing KV surface
	// rather than through vector's own permissioned capabilities
	// (go-qrdb vector-replicated review, B3).
	if vector.IsForgedKey(key) {
		return nil, &vector.ForgedKeyError{Key: key}
	}
	val, err := e.stg.Get(key)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	return val, nil
}

// listKeys returns a sorted slice of key strings matching the prefix,
// excluding the reserved 0x00 namespace.
func (e *KVEngine) listKeys(prefix string) (interface{}, error) {
	keys, err := e.stg.List([]byte(prefix))
	if err != nil {
		return nil, err
	}
	result := make([]string, 0, len(keys))
	for _, k := range keys {
		if statemachine.IsReservedKey(k) {
			continue
		}
		result = append(result, string(k))
	}
	sort.Strings(result)
	return result, nil
}

// scanPrefix scans keys matching a prefix and returns a map of key to
// value bytes, excluding the reserved 0x00 namespace.
func (e *KVEngine) scanPrefix(pq *statemachine.PrefixQuery) (interface{}, error) {
	result := make(map[string][]byte)
	count := 0

	iter := e.stg.NewIterator(&storage.IteratorOptions{
		LowerBound: pq.Prefix,
		UpperBound: prefixEndBytes(pq.Prefix),
	})
	defer func() { _ = iter.Close() }()

	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if !bytes.HasPrefix(iter.Key(), pq.Prefix) {
			break
		}
		if statemachine.IsReservedKey(iter.Key()) {
			continue
		}

		// Copy key and value to avoid iterator invalidation.
		key := make([]byte, len(iter.Key()))
		copy(key, iter.Key())
		val := make([]byte, len(iter.Value()))
		copy(val, iter.Value())

		result[string(key)] = val
		count++

		if pq.Limit > 0 && count >= pq.Limit {
			break
		}
	}

	if err := iter.Error(); err != nil {
		return nil, err
	}

	return result, nil
}

// lookupIndexQuery performs an exact-match index query.
func (e *KVEngine) lookupIndexQuery(q index.IndexQueryRequest) (interface{}, error) {
	idx, exists := e.indexes[q.IndexName]
	if !exists {
		return nil, &index.NotFoundError{Name: q.IndexName}
	}
	keys, err := idx.Get(q.Value)
	if err != nil {
		return nil, err
	}
	return dropSystemKeys(keys), nil
}

// lookupIndexScan performs a range index scan.
func (e *KVEngine) lookupIndexScan(q index.IndexScanRequest) (interface{}, error) {
	idx, exists := e.indexes[q.IndexName]
	if !exists {
		return nil, &index.NotFoundError{Name: q.IndexName}
	}
	entries, err := idx.Scan(q.Start, q.End)
	if err != nil {
		return nil, err
	}
	return dropSystemEntries(entries), nil
}

// pageOverlapError refuses a page of the index name when another index has
// entries in its key range (indexNamesOverlap). Index entries are stored
// under "idx:<name>:<term>:<key>", whatever the index's kind, so a compound
// index and a single-field index of one name store theirs in one range, the
// entries of "a:b" lie in the range of "a", and an entry of "a" with the
// value "b:x" has the very key of an entry of "a:b" with the value "x": no
// page can tell them apart, so it refuses rather than return another index's
// entries. others yields the name of every other index: name itself is left
// out of the map that holds it (namesExcept), and not of the other kind's.
// It returns nil when no other index shares the range.
// pageEncodingError refuses a page of the index name, idx, when its
// definition records a text encoding that does not sort by value, with the
// refusal PageFrom gives, naming the index and the encoding it records. The
// engines check it first, before the index's page capability, the indexes
// sharing its key range or its storage, so a legacy text index is refused as
// such whatever else would refuse it (#2625, Codex P1 kv_engine.go:2443). It
// returns nil for a numeric index, an ordered text index, or an index whose
// definition cannot be read.
func pageEncodingError(name string, idx index.Index) error {
	configured, ok := idx.(interface{ Config() index.IndexConfig })
	if !ok {
		return nil
	}
	cfg := configured.Config()
	if cfg.ValueType == index.IndexValueTypeNumeric || cfg.OrdersText() {
		return nil
	}
	return &index.PageUnsupportedError{IndexName: name, Reason: fmt.Sprintf("its text entries are recorded at encoding version %d, which does not sort by value; rebuild the index at encoding version %d", cfg.TextEncoding, index.TextEncodingVersion)}
}

func pageOverlapError(name string, others ...iter.Seq[string]) error {
	for _, names := range others {
		for other := range names {
			if indexNamesOverlap(name, other) {
				return &index.PageUnsupportedError{IndexName: name, Reason: fmt.Sprintf("its entries share a key range with index %q", other)}
			}
		}
	}
	return nil
}

// indexNamesOverlap reports whether the key ranges of two indexes named a and
// b intersect: the names are equal (a single-field and a compound index), or
// one extends the other past a colon (pageOverlapError).
func indexNamesOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+":") || strings.HasPrefix(b, a+":")
}

// rebuildClearsOther reports whether a rebuild of the held index name would
// clear entries of another live index, and the reason it is refused then. A
// compound index keeps its entries under the same prefix per name, so one
// named name itself shares the range too. The reason is applied state: it
// names the least-named single-field index sharing the range or, with none,
// the least-named compound index. The caller holds e.indexMu.
func (e *KVEngine) rebuildClearsOther(name string) (string, bool) {
	if other, collides := index.NameRangeCollision(name, e.indexes); collides {
		return index.NameRangeReplaceMessage(name, other), true
	}
	for _, other := range slices.Sorted(maps.Keys(e.compoundIndexes)) {
		if indexNamesOverlap(name, other) {
			return fmt.Sprintf("rebuilding index %q would clear entries of compound index %q, which shares its key range: drop index %q and create it under another name, where neither name is the other extended by ':'", name, other, name), true
		}
	}
	return "", false
}

// namesExcept yields the keys of m other than name.
func namesExcept[V any](m map[string]V, name string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for n := range m {
			if n != name && !yield(n) {
				return
			}
		}
	}
}

// dropIndexEntries removes the catalog record a create of the revised form
// wrote for the dropped index name, and nothing else: a KV drop writes what
// the release before writes. It deletes no entry, because none can be told
// from a record: an entry is the key "idx:<name>:<term>:<key>" with an empty
// value, and a KV record of any key, an empty-valued one at the very key of
// an entry included, is stored in the same form (#2625, Codex P0
// kv_engine.go:2330). The entries stay; a later create of the name clears its
// own range before it builds, and a page of an index whose range they share
// refuses them as entries no record gives it (lookupIndexPage).
//
// applied reports whether storage holds the drop. With no catalog record
// there is nothing to write and applied is true. A failed commit is resolved
// from the catalog record storage then holds (revisedCommitOutcome, with the
// record absent as the batch's): applied is true with the error when storage
// kept the delete, false when it refused it, and false with a
// *revisedCommitError when that cannot be read, so the engine refuses until
// it is opened again (#2625, Codex P1 kv_engine.go:2242).
func (e *KVEngine) dropIndexEntries(name string, _ index.Index) (applied bool, err error) {
	if !e.indexKeyOrderRecord[name] {
		return true, nil
	}
	prior, err := e.stg.Get(index.CatalogKey(name))
	if err != nil {
		return false, fmt.Errorf("engine: drop of index %q: read its catalog record: %w", name, err)
	}
	batch := e.stg.Batch()
	defer func() { _ = batch.Close() }()
	if err := batch.Delete(index.CatalogKey(name)); err != nil {
		return false, fmt.Errorf("engine: drop of index %q: delete its catalog record: %w", name, err)
	}
	if err := batch.Commit(); err != nil {
		applied, err := e.revisedCommitOutcome(name, nil, prior, err)
		var unknown *revisedCommitError
		if errors.As(err, &unknown) {
			unknown.drop = true
		}
		return applied, err
	}
	return true, nil
}

// markClearedRange records that the clear of the key range of name -- the
// one a create or a registration of name runs before it builds, or a failed
// registration as it rolls back -- removes the entries every other live
// index sharing that range (indexNamesOverlap) holds in it (clearedIndexes).
// The mark outlives name: its backfill puts back only its own entries, and
// its drop deletes nothing. The caller holds e.indexMu for writing.
func (e *KVEngine) markClearedRange(name string) {
	for other := range namesExcept(e.indexes, name) {
		if indexNamesOverlap(name, other) {
			e.markClearedIndex(other, clearedIndex{idx: e.indexes[other], created: name})
		}
	}
}

// markCompoundClearedRange records that the clear of the key range of the
// compound index name -- the one its registration runs before it builds, or
// its rollback -- removes the entries every live single-field index sharing
// that range holds in it, one named name included, since a compound and a
// single-field index keep their entries under one prefix per name
// (clearedIndexes; #2625, Codex P1 kv_engine.go:1918). The caller holds
// e.indexMu for writing.
func (e *KVEngine) markCompoundClearedRange(name string) {
	for other, idx := range e.indexes {
		if indexNamesOverlap(name, other) {
			e.markClearedIndex(other, clearedIndex{idx: idx, created: name})
		}
	}
}

// markClearedIndex records cleared as the mark of the live index name
// (clearedIndexes). The caller holds e.indexMu for writing, or the engine is
// not yet shared.
func (e *KVEngine) markClearedIndex(name string, cleared clearedIndex) {
	if e.clearedIndexes == nil {
		e.clearedIndexes = make(map[string]clearedIndex)
	}
	e.clearedIndexes[name] = cleared
}

// markRestoredIndexes marks each index a fresh engine restored from the
// catalog (restoreIndexes) without an entry its records give it
// (indexEntriesComplete) as cleared in part (clearedIndexes), so its pages
// are refused until a create rebuilds it. The mark markClearedRange leaves
// is held in memory only, since the create keeps the writes of the release
// before; a reopened engine reads what that create left from the records
// and entries themselves. An index whose pages are refused anyway
// (pageEncodingError) is not read, and one that cannot be read is marked.
// The engine is not yet shared.
func (e *KVEngine) markRestoredIndexes() {
	targets := make(map[string]restoreTarget, len(e.indexes))
	for name, idx := range e.indexes {
		if t, ok := restoreTargetOf(name, idx, e.indexFields[name], e.indexScopes[name]); ok {
			targets[name] = t
		}
	}
	records := restoredRecords{
		value: func(key []byte) ([]byte, bool, error) {
			value, err := e.stg.Get(key)
			return value, value != nil, err
		},
		each: func(visit func(key, value []byte) bool) error {
			iter := e.stg.NewIterator(nil)
			defer func() { _ = iter.Close() }()
			for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
				if !visit(iter.Key(), iter.Value()) {
					break
				}
			}
			return iter.Error()
		},
	}
	for name := range indexesMissingEntries(targets, e.stg, records) {
		e.markClearedIndex(name, clearedIndex{idx: targets[name].idx})
	}
}

// indexedFieldValue returns the value a single-field index on field over
// scope takes from the record (key, value); the backfills (backfillEach,
// backfillIndexInBatchStrict) take it from here. ok is false for a record
// out of scope, empty, not a JSON object, or without the field.
func indexedFieldValue(key, value []byte, field string, scope []byte) ([]byte, bool) {
	if len(value) == 0 || !KeyInScope(scope, key) {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(value, &fields) != nil {
		return nil, false
	}
	raw, ok := fields[field]
	if !ok {
		return nil, false
	}
	return UnquoteJSON(raw), true
}

// lookupIndexPage reads one page of an index: at most q.Limit+1 entries.
// The caller (Lookup) holds indexMu for reading.
//
// The page and the records its entries name are read from one storage
// snapshot, and every entry the page returns must be one the index's
// definition gives the record it names (pageEntryHeld): an entry no record
// gives the index, such as one a drop before #2625 left in storage in a
// range the index shares, is refused with *index.PageUnsupportedError until
// a create rebuilds the index, never returned as the index's own (#2625,
// Codex P1 kv_engine.go:2316).
func (e *KVEngine) lookupIndexPage(q index.IndexPageRequest) (interface{}, error) {
	if err := index.ValidatePageLimit(q.Limit); err != nil {
		return nil, err
	}
	idx, exists := e.indexes[q.IndexName]
	if !exists {
		// A registered compound index exists (IndexList names it) but
		// reads no page: refuse it as such, not as missing.
		if _, compound := e.compoundIndexes[q.IndexName]; compound {
			return nil, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: "it is a compound index"}
		}
		return nil, &index.NotFoundError{Name: q.IndexName}
	}
	if err := pageEncodingError(q.IndexName, idx); err != nil {
		return nil, err
	}
	pager, ok := idx.(readerPagingIndex)
	if !ok {
		return nil, &index.PageUnsupportedError{IndexName: q.IndexName}
	}
	configured, ok := idx.(interface{ Config() index.IndexConfig })
	if !ok {
		return nil, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: "its entries cannot be checked against the records"}
	}
	if err := pageOverlapError(q.IndexName, namesExcept(e.indexes, q.IndexName), maps.Keys(e.compoundIndexes)); err != nil {
		return nil, err
	}
	// pageEntryHeld below checks only the entries a page returns, so an
	// index that lost entries is refused by its mark (clearedIndexes).
	if cleared, ok := e.clearedIndexes[q.IndexName]; ok && cleared.idx == idx {
		return nil, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: cleared.reason()}
	}
	// A store that cannot read a bounded range is refused before a snapshot
	// of it is taken: a snapshot can copy the store whole, which is the read
	// a page promises not to make (#2625, Codex P1 kv_engine.go:2394).
	if !storage.IteratesBounded(e.stg) {
		return nil, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: "its storage cannot read a bounded range"}
	}
	snap, err := e.stg.Snapshot()
	if err != nil {
		return nil, fmt.Errorf("engine: page of index %q: snapshot storage: %w", q.IndexName, err)
	}
	defer func() { _ = snap.Close() }()
	page, err := pager.PageFrom(snap, q.Start, q.End, q.After, q.Limit, IsSystemKey)
	if err != nil {
		return nil, err
	}
	cfg := configured.Config()
	field, scope := e.indexFields[q.IndexName], e.indexScopes[q.IndexName]
	for _, entry := range page.Entries {
		record, err := snap.Get(entry.Key)
		if err != nil {
			return nil, fmt.Errorf("engine: page of index %q: read the record of an entry: %w", q.IndexName, err)
		}
		if !pageEntryHeld(cfg, field, scope, entry, record) {
			return nil, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: "it holds an entry no stored record gives it, such as one an index drop that shared its key range left; create the index again to rebuild it"}
		}
	}
	return page, nil
}

// pageEntryHeld reports whether the index of cfg, on field over scope,
// gives the record (entry.Key, record) the entry: the record is stored and
// in scope, carries the field, and the value its writes would index
// (index.NormalizeFieldValue) reads as entry.Value, in the form a page
// reports it. A record that is gone holds no entry.
func pageEntryHeld(cfg index.IndexConfig, field string, scope []byte, entry index.PageEntry, record []byte) bool {
	value, ok := indexedFieldValue(entry.Key, record, field, scope)
	if !ok {
		return false
	}
	paged, ok := pageEntryValue(cfg, value)
	return ok && paged == entry.Value
}

// pageEntryValue returns the value a page of the index of cfg reports for
// the entry its writes make of the field value value (indexedFieldValue):
// ok is false for a value they do not index (index.NormalizeFieldValue).
func pageEntryValue(cfg index.IndexConfig, value []byte) (string, bool) {
	term, ok := index.NormalizeFieldValue(value, cfg)
	if !ok {
		return "", false
	}
	if cfg.OrdersText() {
		return string(term), true
	}
	return index.DecodeFieldValue(term, cfg), true
}

// restoreTarget is an index a fresh engine checks against its records
// (indexesMissingEntries): the index on field over scope, and its definition.
type restoreTarget struct {
	idx   index.Index
	cfg   index.IndexConfig
	field string
	scope []byte
}

// restoredRecords reads the records a fresh engine checks its restored
// indexes against, one at a time, so the check holds no more than one page of
// entries and one record in memory however large the store.
type restoredRecords struct {
	// value returns the value of the record under key, ok false when there
	// is none.
	value func(key []byte) (value []byte, ok bool, err error)
	// each calls visit with every record until visit returns false. visit
	// must not keep key or value.
	each func(visit func(key, value []byte) bool) error
}

// restoreTargetOf returns the restore target of idx, an index on field over
// scope, or ok false when its pages are refused anyway (pageEncodingError),
// so there is nothing to check.
func restoreTargetOf(name string, idx index.Index, field string, scope []byte) (restoreTarget, bool) {
	if pageEncodingError(name, idx) != nil {
		return restoreTarget{}, false
	}
	t := restoreTarget{idx: idx, field: field, scope: scope}
	if configured, ok := idx.(interface{ Config() index.IndexConfig }); ok {
		t.cfg = configured.Config()
	}
	return t, true
}

// indexesMissingEntries returns the names of the targets whose entries,
// read through r, are not exactly those their records give them: for every
// record a page shows (IsSystemKey), the entry under the record's key with
// the value the record's field reads as (pageEntryValue), and no other. A
// target that cannot page, whose definition cannot be read, or that cannot
// be read is among them. Nothing is checked, and nothing returned, when r
// cannot read a bounded range, since no page of it is answered
// (index.StoragePebbleIndex.PageFrom refuses it).
//
// A fresh engine checks each index it restores this way. The create or the
// drop of an index sharing its key range (indexNamesOverlap) clears that
// whole range, the entries of the restored one in it included, and writes
// only what the release before writes, so nothing in storage records it; the
// records and the entries themselves are what is durable, and every replica
// holding the same applied state reaches the same verdict (#2625, Codex P1
// mvcc_engine.go:1117). An entry no record gives, such as one a legacy drop
// left under a key its pending writes put back, would be paged without the
// per-record check a KVEngine page makes, so it marks the index as a missing
// entry does (#2625, Codex P1 kv_engine.go:2492).
//
// The check streams: one pass over the records counts, per target, the
// records that give it an entry; then each target's entries are read one
// page at a time, each checked against its record (records.value). Every
// entry belonging to a distinct record, and a record giving one entry at
// most, entries that all belong and as many as the records that give one
// are exactly those entries. It runs only when an engine opens, never within
// a page (#2625, Codex P1 kv_engine.go:2319).
func indexesMissingEntries(targets map[string]restoreTarget, r storage.Reader, records restoredRecords) map[string]bool {
	missing := make(map[string]bool)
	if len(targets) == 0 || !storage.IteratesBounded(r) {
		return missing
	}
	want := make(map[string]int, len(targets))
	err := records.each(func(key, value []byte) bool {
		if IsSystemKey(key) {
			return true
		}
		for name, t := range targets {
			if _, ok := restoredEntryValue(t, key, value); ok {
				want[name]++
			}
		}
		return true
	})
	for name, t := range targets {
		if err != nil {
			missing[name] = true
			continue
		}
		if exact, err := indexEntriesExact(t, r, records, want[name]); err != nil || !exact {
			missing[name] = true
		}
	}
	return missing
}

// restoredEntryValue returns the value the record (key, value) gives the
// index of t, in the form a page reports it, or ok false when it gives none.
func restoredEntryValue(t restoreTarget, key, value []byte) (string, bool) {
	field, ok := indexedFieldValue(key, value, t.field, t.scope)
	if !ok {
		return "", false
	}
	return pageEntryValue(t.cfg, field)
}

// indexEntriesExact reports whether the index of t holds, through r, want
// entries, each the entry its record gives it (restoredEntryValue). It reads
// the index one page at a time and stops at the first entry that does not
// belong, or past want entries.
func indexEntriesExact(t restoreTarget, r storage.Reader, records restoredRecords, want int) (bool, error) {
	pager, ok := t.idx.(readerPagingIndex)
	if !ok || t.cfg.Name == "" {
		return false, nil
	}
	held := 0
	var after []byte
	for {
		page, err := pager.PageFrom(r, nil, nil, after, index.MaxPageLimit, IsSystemKey)
		if err != nil {
			return false, err
		}
		for _, entry := range page.Entries {
			if held++; held > want {
				return false, nil
			}
			value, found, err := records.value(entry.Key)
			if err != nil {
				return false, err
			}
			if !found {
				return false, nil
			}
			if paged, ok := restoredEntryValue(t, entry.Key, value); !ok || paged != entry.Value {
				return false, nil
			}
		}
		if !page.More {
			return held == want, nil
		}
		after = page.Position
	}
}

// lookupIndexList returns the names of all registered indexes.
func (e *KVEngine) lookupIndexList() (interface{}, error) {
	names := make([]string, 0, len(e.indexes)+len(e.compoundIndexes))
	for name := range e.indexes {
		names = append(names, name)
	}
	for name := range e.compoundIndexes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// lookupCompoundIndexQuery performs an exact-match compound index query.
func (e *KVEngine) lookupCompoundIndexQuery(q index.CompoundIndexQueryRequest) (interface{}, error) {
	idx, exists := e.compoundIndexes[q.IndexName]
	if !exists {
		return nil, &index.NotFoundError{Name: q.IndexName}
	}
	return idx.GetCompound(q.Values)
}

// lookupCompoundIndexScan performs a compound index prefix + range scan.
func (e *KVEngine) lookupCompoundIndexScan(q index.CompoundIndexScanRequest) (interface{}, error) {
	idx, exists := e.compoundIndexes[q.IndexName]
	if !exists {
		return nil, &index.NotFoundError{Name: q.IndexName}
	}
	if q.RangeStart == nil && q.RangeEnd == nil {
		// Pure prefix scan -- use GetPrefix.
		return idx.GetPrefix(q.PrefixValues)
	}
	return idx.ScanCompound(q.PrefixValues, q.RangeStart, q.RangeEnd)
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// scanAllKVs scans all key-value pairs in the storage for use by
// backfillIndexComplete.
func (e *KVEngine) scanAllKVs() ([]*service.KeyValue, error) {
	iter := e.stg.NewIterator(nil)
	defer func() { _ = iter.Close() }()

	var kvs []*service.KeyValue
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		key := make([]byte, len(iter.Key()))
		copy(key, iter.Key())
		val := make([]byte, len(iter.Value()))
		copy(val, iter.Value())

		kvs = append(kvs, &service.KeyValue{Key: key, Value: val})
	}

	if err := iter.Error(); err != nil {
		return nil, err
	}

	return kvs, nil
}

// prefixEndBytes computes the exclusive upper bound for a prefix scan.
// It increments the last byte of the prefix to form the end key.
func prefixEndBytes(prefix []byte) []byte {
	if len(prefix) == 0 {
		return nil
	}
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	// All bytes are 0xff; no upper bound needed.
	return nil
}
