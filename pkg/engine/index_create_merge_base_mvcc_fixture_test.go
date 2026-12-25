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

package engine

import (
	"bytes"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// mergeBaseMVCCHandleIndexCreate is MVCCEngine.handleIndexCreate as the
// merge base of go-qrdb#2639 (8f4a5da2665f) has it, kept as a test fixture
// so TestIndexCreateReplay_MergeBase can replay a log of creates without
// KeyOrderRecord through it and through the current handler and compare
// what each leaves. Only the names of the encoding helpers, which moved to
// pkg/internal/indexdef, differ.
func (e *MVCCEngine) mergeBaseMVCCHandleIndexCreate(store *mvcc.Store, _ *lease.Lessor, batch storage.Batch, payload []byte) (sm.Result, []Notification, error) {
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
	// The shard's index cap is checked here, against the index set the create
	// applies over, so it holds across replicas: a check in the service ahead
	// of the proposal let two nodes each admit the last slot.
	if index.CreateExceedsCap(exists, len(e.indexes), opts.MaxIndexes) {
		e.indexMu.Unlock()
		return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil, nil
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
		// at an older one (IndexTextEncodingUpgrade) rebuilds the index from
		// its records, keeping its definition (IndexEncodingRebuildOptions).
		sameDefinition := e.indexValueTypes[name] == valueType && (!opts.Rescope || bytes.Equal(e.indexScopes[name], scope))
		if sameDefinition && !indexdef.TextEncodingUpgrade(existing, hasDefinition(existing), opts) {
			e.indexMu.Unlock()
			return sm.Result{Value: 1}, nil, nil
		}
		if sameDefinition {
			fieldName = e.indexFields[name]
			opts = indexdef.RebuildOptions(definitionOf(existing), opts)
			redefined = true
		} else if kept := indexdef.KeepTextEncoding(existing, true, opts); kept.KeyOrder != opts.KeyOrder {
			opts = kept
			redefined = true
		}
		// A different value type (see IndexCreateValueType) or key scope
		// rebuilds the index at the requested one: the old terms are cleared
		// and only the new scope is backfilled. The stale index leaves the
		// apply view now; readers keep it, over its committed terms, until the
		// batch carrying the rebuild commits, and it is closed then.
		if opts.Rescope && opts.Unique && !bytes.Equal(e.indexScopes[name], scope) {
			check := NewUniqueScopeCheck(fieldName, scope, index.IndexConfig{ValueType: valueType, CaseSensitive: !opts.CaseInsensitive})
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
		e.unpublishIndex(name, existing)
	}
	if redefined {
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
	if opts.Rescope || opts.Catalog {
		if err := idx.ClearBatch(batch); err != nil {
			_ = idx.Close()
			return sm.Result{}, nil, err
		}
		backfillIndexInBatchComplete(batch, scan, idx, fieldName, scope)
	} else {
		if exists {
			e.indexMu.Lock()
			e.withdrawReaderIndex(name)
			e.indexMu.Unlock()
		}
		if err := idx.Clear(); err != nil {
			return sm.Result{}, nil, err
		}
		backfillIndexComplete(scan, idx, fieldName, scope)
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
	e.indexMu.Unlock()

	return sm.Result{Value: 1}, nil, nil
}
