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
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// mergeBaseHandleIndexCreate is KVEngine.handleIndexCreate as the merge
// base of go-qrdb#2639 (8f4a5da2665f) has it, kept as a test fixture so
// TestIndexCreateReplay_MergeBase can replay a log of creates without
// KeyOrderRecord through it and through the current handler and compare
// what each leaves. Only the names of the encoding helpers, which moved to
// pkg/internal/indexdef, differ.
func (e *KVEngine) mergeBaseHandleIndexCreate(payload []byte) (sm.Result, error) {
	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{Value: 1}, err
	}

	// Do not recreate an existing index, and do not let a different owner
	// adopt it either: a create naming an index another owner holds is
	// refused as an application error (go-qrdb#426). A same-owner create
	// asking for a different value type (see IndexCreateValueType) or a
	// different key scope rebuilds the index at the requested one instead:
	// the old terms are cleared and only the new scope is backfilled. A
	// same-owner create diverging in field or uniqueness alone is a no-op.
	valueType := IndexCreateValueType(opts)
	scope := ComposeIndexScope(name, opts.KeyPrefix)
	existing, exists := e.indexes[name]
	// The shard's index cap is checked against the index set the create
	// applies over, so every replica reaches the same verdict.
	if index.CreateExceedsCap(exists, len(e.indexes), opts.MaxIndexes) {
		return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil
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
		// at an older one (IndexTextEncodingUpgrade) rebuilds the index from
		// its records, keeping its definition (IndexEncodingRebuildOptions):
		// the field, uniqueness and case folding the original create chose.
		// Any other rebuild keeps an ordered index ordered
		// (IndexKeepTextEncoding).
		sameDefinition := e.indexValueTypes[name] == valueType && (!opts.Rescope || bytes.Equal(e.indexScopes[name], scope))
		if sameDefinition && !indexdef.TextEncodingUpgrade(existing, hasDefinition(existing), opts) {
			return sm.Result{}, nil
		}
		if sameDefinition {
			fieldName = e.indexFields[name]
			opts = indexdef.RebuildOptions(definitionOf(existing), opts)
			scope = e.indexScopes[name]
		} else {
			opts = indexdef.KeepTextEncoding(existing, true, opts)
		}
		if opts.Rescope && opts.Unique && !bytes.Equal(e.indexScopes[name], scope) {
			check := NewUniqueScopeCheck(fieldName, scope, index.IndexConfig{ValueType: valueType, CaseSensitive: !opts.CaseInsensitive})
			conflict, err := check.ScanConflict(e.scanAllKVs)
			if err != nil {
				return sm.Result{Value: 1}, err
			}
			if conflict {
				return RescopeConflictResult(name), nil
			}
		}
		if err := existing.Close(); err != nil {
			return sm.Result{Value: 1}, err
		}
	}

	cfg := index.IndexConfig{
		Name: name,
		Type: index.IndexTypeNormal,
		// Derived from the command instead of hardcoded true. A DAO field
		// tagged index:"case_insensitive" used to reach here as a
		// case-SENSITIVE index, so a lookup for "Alpha" over a stored "alpha"
		// returned empty with a nil error (go-qrdb#34).
		CaseSensitive: !opts.CaseInsensitive,
		// Sparse was decoded and discarded here. It is now recorded on the
		// config for fidelity with the command, but nothing observable changes
		// yet: no Index implementation reads IndexConfig.Sparse — skipping
		// absent fields happens in the backfill/maintenance callers. Stated
		// rather than claimed, since the field reads like a behaviour switch.
		Sparse: opts.Sparse,
		// The key scope the creator declared, relative to the namespace the
		// name carries (go-qrdb#410).
		KeyPrefix: opts.KeyPrefix,
		Owner:     opts.Owner,
		ValueType: valueType,
	}
	if opts.Unique {
		cfg.Type = index.IndexTypeUnique
		cfg.Unique = true
	}
	// A create builds the index now, so its terms are written at the current
	// encoding; the clear below removes any written earlier.
	cfg.EncodingVersion = index.NumericEncodingVersion
	// Text entries are written in the encoding the command asks for, which
	// it asks for only once every replica can (featuregate.IndexKeyOrder),
	// or that the index it rebuilds already records.
	cfg.TextEncoding = IndexCreateTextEncoding(opts)

	log := e.logger
	if log == nil {
		log = defaultLogger()
	}

	idx, idxErr := index.NewStoragePebbleIndex(e.stg, cfg, log)
	if idxErr != nil {
		return sm.Result{Value: 1}, idxErr
	}

	// Entries already stored under the name -- left by a create applied
	// again over storage that outlived the in-memory index, possibly in an
	// older term encoding -- are cleared before the backfill rebuilds them.
	if err := idx.Clear(); err != nil {
		return sm.Result{Value: 1}, err
	}

	e.indexes[name] = idx
	e.indexFields[name] = fieldName
	e.indexScopes[name] = scope
	e.indexOwners[name] = opts.Owner
	e.indexValueTypes[name] = valueType

	// Backfill the index with the existing data INSIDE its scope. An unscoped
	// backfill would seed the new index with every matching key in the state
	// machine, other databases' and other tenants' included (go-qrdb#410).
	backfillIndexComplete(e.scanAllKVs, idx, fieldName, scope)

	return sm.Result{}, nil
}
