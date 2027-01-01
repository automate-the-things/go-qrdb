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
	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexbatch"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// indexReplacement is the definition replaceIndex refills an index's key
// range at.
type indexReplacement struct {
	field string
	scope []byte
	opts  protocol.IndexCreateOptions
	// strict marks a value-ordered text create of the revised form
	// (pebbleOrderedCreate): its clear, entries and catalog record are staged
	// in the apply batch, and a failure of its refill fails the Update.
	strict bool
	// revised marks a create of the revised form
	// (protocol.IndexCreateOptions.KeyOrderRecord) over text.
	revised bool
	// rescoped has the refill refused, as a rescope conflict, when two
	// records of scope hold one value.
	rescoped bool
	// record is the create's payload, the catalog record unless redefined
	// says opts no longer match it (recordIndexCatalog).
	record    []byte
	redefined bool
}

// replaceIndex clears the key range of index name and, when def is not nil,
// refills it at def and publishes the result; a nil def drops the index the
// store holds under name. It is the only code that does either for a create
// or a drop.
//
// The form of the command decides which records the duplicate checks and the
// refill read: those of batch, the Update's indexed apply batch, or those of
// committed storage (rescopeView, refillView).
//
// The replaced entries stay the ones a reopen serves until batch commits.
// The new entries are staged in batch, or, where nothing in the Update
// stands in the way, committed ahead of it in bounded chunks under a marker,
// with the replaced entries kept in a backup: an Update that does not commit
// puts those back (clearIndexBuild), as Open does after a crash
// (recoverAbandonedBuilds).
//
// refusal is the result of a create refused for a duplicate, before anything
// is cleared or written; it is nil for a replacement that was made. A nil
// batch is refused with an indexBindError, before anything is read.
func (s *PebbleStateMachine) replaceIndex(batch *pebble.Batch, adm *pebbleStorage.Admission, name string, def *indexReplacement) (refusal *sm.Result, err error) {
	if batch == nil {
		return nil, &indexBindError{Name: name}
	}
	if def == nil {
		return nil, s.clearIndex(batch, adm, name)
	}
	opts := def.opts
	valueType := engine.IndexCreateValueType(opts)
	cfg := pebbleIndexConfig(name, opts)
	if def.rescoped {
		// Only a flagged rescope scans the strict range: a numeric create
		// changing type and scope is refilled over the ordinary one.
		conflict, err := s.rescopeHasDuplicates(s.rescopeView(batch, name, def), def.field, def.scope, engine.UniqueCheckConfig(cfg, valueType, opts), opts.Rescope && opts.UniqueStrict)
		if err != nil {
			return nil, err
		}
		if conflict {
			res := engine.RescopeConflictResult(name)
			return &res, nil
		}
	}
	if res, refused, err := s.revisedUniqueDuplicates(batch, name, def.field, def.scope, valueType, opts, def.strict); err != nil {
		return nil, err
	} else if refused {
		return &res, nil
	}

	existing, exists := s.indexes[name]
	c := indexCreate{
		name: name, fieldName: def.field, owner: opts.Owner, scope: def.scope,
		valueType: valueType, cfg: cfg, existing: existing, exists: exists,
		keyOrderRecord: def.revised, uniqueStrict: def.strict && opts.Unique && opts.UniqueStrict,
	}
	idx, err := pebbleindex.NewWithConfig(s.db, name, cfg, pebbleindex.WithGate(indexGate{w: s.seals, s: s, name: name}))
	if err != nil {
		return nil, err
	}
	// Once published, the index is closed by the Update's undo instead
	// (publishIndex).
	published := false
	defer func() {
		if !published {
			_ = idx.Close()
		}
	}()

	inBatch, inPlace, err := s.replacementPath(batch, adm, name, exists, def.strict)
	if err != nil {
		return nil, err
	}
	if inBatch {
		if err := s.refillInBatch(batch, adm, name, idx, def); err != nil {
			return nil, err
		}
		s.publishIndex(c, idx, nil)
		published = true
		return nil, recordIndexCatalog(batch, c, opts, def.record, def.redefined)
	}
	if err := s.refillInChunks(batch, adm, name, idx, def, inPlace); err != nil {
		return nil, err
	}
	s.publishIndex(c, idx, func() { s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: name}) })
	published = true
	if err := batch.Delete(indexBuildMarkerKey(name), nil); err != nil {
		return nil, err
	}
	if inPlace {
		bs, be := indexBackupRange(name)
		if err := batch.DeleteRange(bs, be, nil); err != nil {
			return nil, err
		}
		// Once the update commits, the range holds the published
		// replacement; an update that does not commit abandons the build
		// (publishIndex), whose undo releases the lock.
		s.stageIndexChange(func() {}, func() { s.replacing.release(name) })
	}
	return nil, recordIndexCatalog(batch, c, opts, def.record, def.redefined)
}

// clearIndex drops the index the store holds under name. The clear is staged
// in the update's batch, as the entries the update itself wrote are, and the
// index is closed only once the update has committed: a refused update leaves
// the index published with every entry. A value-ordered create recorded the
// definition in the index catalog; the drop removes it in the same batch, so
// a reopened store or a snapshot recovery never restores the dropped index.
func (s *PebbleStateMachine) clearIndex(batch *pebble.Batch, adm *pebbleStorage.Admission, name string) error {
	idx := s.indexes[name]
	if err := admittedIndex(idx, adm, batch).Clear(); err != nil {
		return err
	}
	if err := deleteCatalogRecord(batch, name); err != nil {
		return err
	}
	restore := s.indexDefinitionRestore(name)
	s.forgetIndex(name)
	s.noteDropped(batch, name)
	s.stageIndexChange(restore, func() { _ = idx.Close() })
	return nil
}

// refillView returns the reader a create of index name takes its records
// from: batch, the indexed apply batch, for a create applied with
// protocol.IndexCreateOptions.KeyOrder, so its entries follow the deletes and
// puts earlier entries of the same Update staged, and for a text create of a
// name a strict create of the same Update built (batchBuilt). A command
// without the flag applies with it over an ordered index
// (indexdef.KeepTextEncoding); otherwise it reads committed storage: a
// command form keeps the rules it was proposed under, so members of every
// release that apply it reach one state (docs/SPEC.md, index-key-order).
func (s *PebbleStateMachine) refillView(batch *pebble.Batch, name string, def *indexReplacement) pebble.Reader {
	if def.opts.KeyOrder || s.readsBatchBuild(name, def) {
		return batch
	}
	return s.db
}

// rescopeView returns the reader the rescope check of a create of index name
// reads (indexReplacement.rescoped): batch for a strict create, for a text
// create of a name a strict create of the same Update built, and for a
// numeric create without Rescope, which checks what its refill reads. The
// check of any other rescope reads committed storage, with KeyOrder too, as
// refillView says of a command form.
func (s *PebbleStateMachine) rescopeView(batch *pebble.Batch, name string, def *indexReplacement) pebble.Reader {
	if def.strict || s.readsBatchBuild(name, def) {
		return batch
	}
	if !def.opts.Rescope {
		return s.refillView(batch, name, def)
	}
	return s.db
}

// readsBatchBuild reports whether def is a text create of a name a strict
// create earlier in the same Update built: it replaces entries the batch
// alone holds, so it reads the records that create read.
func (s *PebbleStateMachine) readsBatchBuild(name string, def *indexReplacement) bool {
	return s.batchBuilt[name] && engine.IndexCreateValueType(def.opts) != index.IndexValueTypeNumeric
}

// replacementPath decides where a create of index name builds its entries:
// staged in the update batch (inBatch), or committed ahead of it in bounded
// chunks, over a backup of the entries it replaces when there are any
// (inPlace). The path does not change which records the create reads
// (refillView), so either leaves the same entries.
//
// The batch holds the build of a strict create, whose crash or failed commit
// leaves nothing of it (go-qrdb#2633); of a create whose key range overlaps
// that of a strict one in the same Update, so the two keep their order there
// (go-qrdb#2677); and of one whose range overlaps a drop or a clear staged
// earlier in the same Update (the drop of "a" covers the entries of "a:b"),
// so those deletions come before the rebuilt entries and never erase them.
//
// Any other create that replaces an index, or whose key range committed
// storage already holds entries under (an index created without a catalog
// record, absent from s.indexes after a reopen), builds in place when
// nothing of its Update stands in the way (replacesInPlace), so the memory
// it holds stays bounded however many records it indexes, and in the batch
// otherwise. A create of a name nothing is stored under has nothing to back
// up.
func (s *PebbleStateMachine) replacementPath(batch *pebble.Batch, adm *pebbleStorage.Admission, name string, exists, strict bool) (inBatch, inPlace bool, err error) {
	if strict || s.replacementOverlaps(name) || s.stagedClearOverlaps(batch, name) {
		return true, false, nil
	}
	held := exists
	if !held {
		if held, err = committedRangeHeld(s.db, adm, name); err != nil {
			return false, false, err
		}
	}
	if !held {
		return false, false, nil
	}
	inPlace, err = replacesInPlace(s.db, batch, adm, name)
	return !inPlace, inPlace, err
}

// refillInBatch stages, in batch, the clear of idx's key range and its
// entries at def, after the writes the Update made before it. The entries it
// replaces stay in storage, published, until the Update commits.
func (s *PebbleStateMachine) refillInBatch(batch *pebble.Batch, adm *pebbleStorage.Admission, name string, idx *pebbleindex.Index, def *indexReplacement) error {
	bound, ok := indexbatch.Bind(idx, batch)
	if !ok {
		return &indexBindError{Name: name}
	}
	view := admittedIndex(bound, adm, batch)
	if err := view.Clear(); err != nil {
		return err
	}
	s.noteDropped(batch, name)
	if def.strict {
		if s.batchBuilt == nil {
			s.batchBuilt = make(map[string]bool)
		}
		s.batchBuilt[name] = true
	}
	return s.backfillEntries(s.refillView(batch, name, def), view.Put, def.field, def.scope, adm, def.strict, def.strict && def.opts.UniqueStrict)
}

// refillInChunks commits idx's entries at def to storage ahead of the
// Update, in chunks of backfillChunkKeys, so the memory a create holds stays
// bounded however many records it indexes. The range is first cleared, of
// the entries a create applied again finds there, or, in place, of the
// entries it replaces once they are copied to their backup
// (beginIndexReplace). The clear and the build's marker commit together:
// until the Update that publishes the index deletes the marker, a reopen
// finds the build unpublished and undoes it (recoverAbandonedBuilds). The
// chunks are visible in storage before that, so a refill that fails abandons
// them (abandonBuild).
func (s *PebbleStateMachine) refillInChunks(batch *pebble.Batch, adm *pebbleStorage.Admission, name string, idx *pebbleindex.Index, def *indexReplacement, inPlace bool) error {
	if err := adm.Writable(); err != nil {
		return err
	}
	if inPlace {
		// Direct calls to the replaced index stay out of its range from
		// here until the replacement publishes or is put back.
		s.replacing.hold(name)
		if begun, err := beginIndexReplace(s.db, adm, name); err != nil {
			if begun {
				s.abandonBuild(name, adm)
			} else {
				s.replacing.release(name)
			}
			return err
		}
		// A later create of the update whose key range overlaps this one
		// stages its build in the batch, as after a drop.
		s.noteDropped(batch, name)
	} else {
		start, end := pebbleindex.KeyRange(name)
		if err := beginIndexBuild(s.db, name, start, end); err != nil {
			return err
		}
	}
	chunks := &backfillChunks{db: s.db, idx: idx, adm: adm, update: batch}
	defer chunks.close()
	err := s.backfillEntries(s.refillView(batch, name, def), chunks.put, def.field, def.scope, adm, false, false)
	if err == nil {
		err = chunks.flush()
	}
	if err != nil {
		s.abandonBuild(name, adm)
	}
	return err
}

// bindReplacements records, before the first entry of the Update applies,
// the name of each index an entry of entries may rebuild by the
// value-ordered path of the revised form: a text create, top-level or
// wrapped in a guard, that carries
// protocol.IndexCreateOptions.KeyOrderRecord or applies over an index the
// revised form built, which pebbleHandleIndexCreate rebuilds by that path
// even when the create names no key-order flag. A create ahead of it whose
// key range overlaps the rebuild's then stages its own entries in the batch
// the rebuild commits (replacementPath), as every other index write of an
// Update is staged there (updateIndexes), so no entry of the Update writes
// the range outside the batch and a failed commit leaves none of them
// (go-qrdb#2677).
//
// Recording a name changes only where entries are written, not which records
// a create reads (refillView), so it reaches the same index either way.
func (s *PebbleStateMachine) bindReplacements(entries []sm.Entry) {
	s.batchReplacements = nil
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
		if s.batchReplacements == nil {
			s.batchReplacements = make(map[string]bool)
		}
		s.batchReplacements[name] = true
	}
}

// replacementOverlaps reports whether the running Update rebuilds, by the
// revised form (bindReplacements), an index whose key range intersects that
// of index name: name itself, or one whose name prefixes the other's, as
// "a" and "a:b".
func (s *PebbleStateMachine) replacementOverlaps(name string) bool {
	for rebuilt := range s.batchReplacements {
		if replaceRangesOverlap(rebuilt, name) {
			return true
		}
	}
	return false
}
