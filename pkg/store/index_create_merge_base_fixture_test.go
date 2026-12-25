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

	"github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexbatch"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// mergeBaseHandleIndexCreate is pebbleHandleIndexCreate as the merge base
// of go-qrdb#2639 (8f4a5da2665f) has it, kept as a test fixture so
// TestIndexCreateReplay_MergeBase can replay a log of creates without
// KeyOrderRecord through it and through the current handler and compare
// what each leaves. Only the names of helpers the branch moved differ: the
// encoding helpers live in pkg/internal/indexdef, a store-bound index no
// longer reports its definition (the store keeps it in indexConfigs, which
// the fixture maintains), and the rescope check names the view it reads.
// On the merge base every index write reached the database at once, in
// apply order; on this branch an update stages the index writes of its
// puts in the apply batch. The fixture therefore stages its own clear and
// backfill in that batch too (indexbatch.Bind), so they apply in the
// order the merge base applied them: its clear removes an entry an
// earlier put of the same update staged, as the merge base's clear
// removed the entry that put wrote.
func (s *PebbleStateMachine) mergeBaseHandleIndexCreate(_ *PebbleStateMachine, batch *pebble.Batch, payload []byte) (sm.Result, []pebbleNotification, error) {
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
	// The shard's index cap is checked against the index set the create
	// applies over, so every replica reaches the same verdict.
	if index.CreateExceedsCap(exists, len(s.indexes), opts.MaxIndexes) {
		return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil, nil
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
		// at an older one (engine.IndexTextEncodingUpgrade) rebuilds the
		// index from its records, keeping its definition
		// (engine.IndexEncodingRebuildOptions). Any other rebuild keeps an
		// ordered index ordered (engine.IndexKeepTextEncoding).
		sameDefinition := s.indexValueTypes[name] == valueType && (!opts.Rescope || bytes.Equal(s.indexScopes[name], scope))
		if sameDefinition && !indexdef.TextEncodingUpgrade(existing, true, opts) {
			return sm.Result{Value: 1}, nil, nil
		}
		if sameDefinition {
			fieldName = s.indexFields[name]
			opts = indexdef.RebuildOptions(s.indexConfigs[name], opts)
			scope = s.indexScopes[name]
			redefined = true
		} else if kept := indexdef.KeepTextEncoding(existing, true, opts); kept.KeyOrder != opts.KeyOrder {
			opts = kept
			redefined = true
		}
		if opts.Rescope && opts.Unique && !bytes.Equal(s.indexScopes[name], scope) {
			conflict, err := s.rescopeHasDuplicates(s.db, fieldName, scope, index.IndexConfig{ValueType: valueType, CaseSensitive: !opts.CaseInsensitive}, false)
			if err != nil {
				return sm.Result{}, nil, err
			}
			if conflict {
				return engine.RescopeConflictResult(name), nil, nil
			}
		}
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
	idx, idxErr := pebbleindex.NewWithConfig(s.db, name, index.IndexConfig{
		Name:      name,
		Unique:    opts.Unique,
		Sparse:    opts.Sparse,
		ValueType: engine.IndexCreateValueType(opts),
		// The key scope the creator declared, so the definition an
		// encoding-only rebuild keeps is complete.
		KeyPrefix: opts.KeyPrefix,
		// A create builds the index now, at the current term encoding.
		EncodingVersion: index.NumericEncodingVersion,
		// Text entries in the encoding the command asks for, which it asks
		// for only once every replica can (featuregate.IndexKeyOrder).
		TextEncoding:  engine.IndexCreateTextEncoding(opts),
		CaseSensitive: !opts.CaseInsensitive,
		Owner:         opts.Owner,
	})
	if idxErr != nil {
		return sm.Result{}, nil, idxErr
	}
	// writer stages the clear and the backfill in the apply batch, after
	// the index writes the update's earlier entries staged there.
	var writer index.Index = idx
	if batch != nil {
		bound, ok := indexbatch.Bind(idx, batch)
		if !ok {
			_ = idx.Close()
			return sm.Result{}, nil, &indexBindError{Name: name}
		}
		writer = bound
	}

	// Entries already stored under the name -- left by a create applied
	// again over storage that outlived the in-memory index, possibly in an
	// older term encoding -- are cleared before the backfill rebuilds them.
	if err := writer.Clear(); err != nil {
		return sm.Result{}, nil, err
	}

	// The composed scope bounds maintenance on every subsequent write and
	// this create's own backfill below.
	s.indexes[name] = idx
	s.indexOwners[name] = opts.Owner
	s.indexFields[name] = fieldName
	s.indexScopes[name] = scope
	s.indexValueTypes[name] = valueType
	s.indexConfigs[name] = pebbleIndexConfig(name, opts)

	// A value-ordered create (opts.KeyOrder, proposed only once every member
	// applies it, featuregate.IndexKeyOrder) backfills from the indexed
	// apply batch, so its entries include the records earlier entries of the
	// same Update staged: a member that applies those entries in separate
	// Updates reaches the same index. It also records its definition, text
	// encoding included, in the index catalog in the same batch, so a
	// reopened store or a snapshot recovery restores the index at the
	// encoding its entries were written in (restoreIndexes). A create
	// without the flag reads committed storage and writes no record, as a
	// member that predates the flag does; it removes a record an earlier
	// create under the name left, so no stale definition is restored.
	if opts.KeyOrder && batch != nil {
		if redefined {
			rebuilt, err := indexdef.Record(name, fieldName, opts)
			if err != nil {
				return sm.Result{}, nil, err
			}
			record = rebuilt
		}
		s.backfillIndex(batch, writer, fieldName, scope)
		if err := batch.Set(index.CatalogKey(name), record, nil); err != nil {
			return sm.Result{}, nil, err
		}
		return sm.Result{Value: 1}, nil, nil
	}
	s.backfillIndex(s.db, writer, fieldName, scope)
	if exists {
		if err := deleteCatalogRecord(batch, name); err != nil {
			return sm.Result{}, nil, err
		}
	}

	return sm.Result{Value: 1}, nil, nil
}
