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
	"errors"
	"log/slog"
	"slices"
	"strings"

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

// rangeMember is an index replaceIndex fills in the key range it cleared: the
// one a create names, or one sharing the range (sharer), refilled at the
// definition it holds.
type rangeMember struct {
	create indexCreate
	idx    *pebbleindex.Index
	sharer bool
	// strict and uniqueStrict are the refill's (backfillEntries). A sharer's
	// is strict, so it is never published short of an entry storage failed.
	strict, uniqueStrict bool
}

// replaceIndex clears the key range of index name and, when def is not nil,
// refills it at def and publishes the result; a nil def drops the index the
// store holds under name. It is the only code that does either for a create
// or a drop.
//
// The clear covers every index whose key range overlaps name's, as "a:b"
// does "a" (rangeSharers), so each of those is refilled too, at the
// definition it holds, after name and in name order. One whose refill fails
// is unpublished, with its catalog record, rather than left short of
// entries.
//
// The duplicate checks and the refill read the records through batch, the
// Update's indexed apply batch, whatever form the command has. They see
// every delete and put an earlier entry of the same Update staged, so the
// index holds an entry for each live record and none for a deleted one, and
// the command leaves the state it leaves when each entry of the log is
// applied in an Update of its own.
//
// The replaced entries stay the ones a reopen serves until batch commits.
// The new entries are staged in batch, or, where nothing in the Update
// stands in the way, committed ahead of it in bounded chunks under a marker,
// with the replaced entries kept in a backup: an Update that does not commit
// puts those back (clearIndexBuild), as Open does after a crash
// (recoverAbandonedBuilds).
//
// refusal is the result of a create refused for a duplicate, before anything
// is cleared or written; it is nil for a replacement that was made.
func (s *PebbleStateMachine) replaceIndex(batch *pebble.Batch, adm *pebbleStorage.Admission, name string, def *indexReplacement) (refusal *sm.Result, err error) {
	root, sharers := s.rangeSharers(name)
	if def == nil && len(sharers) == 0 {
		return nil, s.clearIndex(batch, adm, name)
	}
	_, exists := s.indexes[name]
	var members []rangeMember
	// Once published, an index is closed by the Update's undo instead
	// (publishIndex).
	published := false
	defer func() {
		if !published {
			for _, m := range members {
				_ = m.idx.Close()
			}
		}
	}()
	if def != nil {
		if refusal, err := s.replacementRefused(batch, name, def); refusal != nil || err != nil {
			return refusal, err
		}
		opts := def.opts
		m, err := s.newRangeMember(indexCreate{
			name: name, fieldName: def.field, owner: opts.Owner, scope: def.scope,
			valueType: engine.IndexCreateValueType(opts), cfg: pebbleIndexConfig(name, opts),
			keyOrderRecord: def.revised, uniqueStrict: def.strict && opts.Unique && opts.UniqueStrict,
		})
		if err != nil {
			return nil, err
		}
		m.strict, m.uniqueStrict = def.strict, def.strict && opts.UniqueStrict
		members = append(members, m)
	}
	for _, sharer := range sharers {
		m, err := s.newRangeMember(s.heldDefinition(sharer))
		if err != nil {
			return nil, err
		}
		m.sharer, m.strict, m.uniqueStrict = true, true, s.indexUniqueStrict[sharer]
		members = append(members, m)
	}

	inBatch, inPlace, err := s.replacementPath(batch, adm, root, exists || len(sharers) > 0, def != nil && def.strict)
	if err != nil {
		return nil, err
	}
	var failed map[string]bool
	if inBatch {
		failed, err = s.refillInBatch(batch, adm, root, members)
	} else {
		failed, err = s.refillInChunks(batch, adm, root, members, inPlace)
	}
	if err != nil {
		return nil, err
	}

	published = true
	if !inBatch {
		// The chunks are in storage already: an update that does not commit
		// abandons the build, whose undo clears them and releases the range.
		s.stageIndexChange(func() { s.abandonedBuilds = append(s.abandonedBuilds, abandonedBuild{name: root}) }, nil)
	}
	var withdrawn []string
	if def == nil {
		withdrawn = append(withdrawn, name)
	}
	for _, m := range members {
		if failed[m.create.name] {
			_ = m.idx.Close()
			withdrawn = append(withdrawn, m.create.name)
			continue
		}
		s.publishIndex(m.create, m.idx)
	}
	for _, n := range withdrawn {
		if err := s.unpublishIndex(batch, n); err != nil {
			return nil, err
		}
	}
	if def != nil {
		if err := recordIndexCatalog(batch, members[0].create, def.opts, def.record, def.redefined); err != nil {
			return nil, err
		}
	}
	if inBatch {
		return nil, nil
	}
	if err := batch.Delete(indexBuildMarkerKey(root), nil); err != nil {
		return nil, err
	}
	if inPlace {
		bs, be := indexBackupRange(root)
		if err := batch.DeleteRange(bs, be, nil); err != nil {
			return nil, err
		}
		// Once the update commits, the range holds the published
		// replacement; an update that does not commit abandons the build,
		// whose undo releases the lock.
		s.stageIndexChange(func() {}, func() { s.replacing.release(root) })
	}
	return nil, nil
}

// rangeSharers returns the published indexes, name aside, that a replacement
// of index name refills, in name order, and the root whose key range it
// clears. Key ranges nest: the range of "a" holds that of "a:b". The root is
// the shortest of name and the published names whose range holds name's.
// One key can be an entry of both "a" and "a:b", so neither can be cleared
// and refilled without the other, and the refill of "a" reaches the rest of
// its range, "a:c" included.
func (s *PebbleStateMachine) rangeSharers(name string) (root string, sharers []string) {
	return sharersAmong(s.indexes, name)
}

// sharersAmong is rangeSharers with the names of indexes as the published
// ones.
func sharersAmong[V any](indexes map[string]V, name string) (root string, sharers []string) {
	root = name
	for other := range indexes {
		if len(other) < len(root) && replaceRangesOverlap(other, name) {
			root = other
		}
	}
	for other := range indexes {
		if other != name && replaceRangesOverlap(other, root) {
			sharers = append(sharers, other)
		}
	}
	slices.Sort(sharers)
	return root, sharers
}

// heldDefinition returns the definition of the index published under name.
func (s *PebbleStateMachine) heldDefinition(name string) indexCreate {
	return indexCreate{
		name: name, fieldName: s.indexFields[name], owner: s.indexOwners[name], scope: s.indexScopes[name],
		valueType: s.indexValueTypes[name], cfg: s.indexConfigs[name],
		keyOrderRecord: s.indexKeyOrderRecord[name], uniqueStrict: s.indexUniqueStrict[name],
	}
}

// heldDefinitions returns, in name order, the definitions of the published
// indexes a snapshot recovery may have to fill again, or, after one that
// failed once it had withdrawn them, of those published before it. An index
// with no recorded configuration cannot be opened again, so it is left out.
func (s *PebbleStateMachine) heldDefinitions() []indexCreate {
	if s.recoveryErr != nil {
		return s.withdrawn
	}
	var defs []indexCreate
	for name := range s.indexes {
		if _, defined := s.indexConfigs[name]; defined {
			defs = append(defs, s.heldDefinition(name))
		}
	}
	slices.SortFunc(defs, func(a, b indexCreate) int { return strings.Compare(a.name, b.name) })
	return defs
}

// withdrawIndexes closes and forgets every published index, keeping its
// definition (withdrawn), and has the store refuse every call (recoveryErr).
// A snapshot recovery runs it right before its commit: the handles callers
// hold belong to the data the commit replaces.
func (s *PebbleStateMachine) withdrawIndexes() {
	s.withdrawn = s.heldDefinitions()
	s.recoveryErr = &recoveryIncompleteError{}
	for name, idx := range s.indexes {
		_ = idx.Close()
		s.forgetIndex(name)
	}
}

// refillUnrecorded stages in batch, which holds the snapshot a recovery
// installs, the entries of the indexes the store holds (heldDefinitions)
// that the snapshot's catalog does not record, and returns their
// definitions. The snapshot carries the entries of the replica that sent it,
// which may have held such an index at another definition, so each is
// refilled from the snapshot's records at the definition held here. The
// refill clears the whole key range and so covers every index sharing it
// (rangeSharers), the recorded ones at the definition the snapshot records.
//
// An index that stores ordered text always has a record, so one without was
// dropped by the snapshot's log and is not kept. Nothing is kept, or staged,
// for a snapshot whose catalog does not decode: restoreIndexes refuses it
// once it is installed.
func (s *PebbleStateMachine) refillUnrecorded(batch *pebble.Batch, adm *pebbleStorage.Admission) ([]indexCreate, error) {
	recorded, err := recordedIndexes(batch)
	var undecodable *indexRecordError
	if errors.As(err, &undecodable) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defs := make(map[string]indexCreate, len(recorded))
	for _, c := range recorded {
		defs[c.name] = c
	}
	var kept []indexCreate
	for _, c := range s.heldDefinitions() {
		if _, ok := defs[c.name]; !ok && !c.cfg.OrdersText() {
			kept = append(kept, c)
		}
	}
	for _, c := range kept {
		defs[c.name] = c
	}
	refilled := make(map[string]bool)
	for _, c := range kept {
		root, sharers := sharersAmong(defs, c.name)
		if refilled[root] {
			continue
		}
		refilled[root] = true
		names := append(sharers, c.name)
		slices.Sort(names)
		if err := s.refillDefinitions(batch, adm, root, names, defs); err != nil {
			return nil, err
		}
	}
	return kept, nil
}

// refillDefinitions stages in batch the clear of root's key range and the
// entries of the indexes names, at their definitions in defs. It publishes
// none of them, and the failure of any fails it.
func (s *PebbleStateMachine) refillDefinitions(batch *pebble.Batch, adm *pebbleStorage.Admission, root string, names []string, defs map[string]indexCreate) error {
	members := make([]rangeMember, 0, len(names))
	defer func() {
		for _, m := range members {
			_ = m.idx.Close()
		}
	}()
	for _, name := range names {
		m, err := s.newRangeMember(defs[name])
		if err != nil {
			return err
		}
		m.strict, m.uniqueStrict = true, m.create.uniqueStrict
		members = append(members, m)
	}
	_, err := s.refillInBatch(batch, adm, root, members)
	return err
}

// newRangeMember opens the index c defines, which replaces the one published
// under c's name, if any.
func (s *PebbleStateMachine) newRangeMember(c indexCreate) (rangeMember, error) {
	c.existing, c.exists = s.indexes[c.name]
	idx, err := pebbleindex.NewWithConfig(s.db, c.name, c.cfg, pebbleindex.WithGate(indexGate{w: s.seals, s: s, name: c.name}))
	if err != nil {
		return rangeMember{}, err
	}
	return rangeMember{create: c, idx: idx}, nil
}

// replacementRefused returns the refusal of a create of index name at def
// when two records it covers hold one value its options keep unique, nil
// when it is not refused. It writes nothing.
func (s *PebbleStateMachine) replacementRefused(batch *pebble.Batch, name string, def *indexReplacement) (*sm.Result, error) {
	opts := def.opts
	valueType := engine.IndexCreateValueType(opts)
	if def.rescoped {
		// Only a flagged rescope scans the strict range: a numeric create
		// changing type and scope is refilled over the ordinary one.
		conflict, err := s.rescopeHasDuplicates(batch, def.field, def.scope, engine.UniqueCheckConfig(pebbleIndexConfig(name, opts), valueType, opts), opts.Rescope && opts.UniqueStrict)
		if err != nil {
			return nil, err
		}
		if conflict {
			res := engine.RescopeConflictResult(name)
			return &res, nil
		}
	}
	res, refused, err := s.revisedUniqueDuplicates(batch, name, def.field, def.scope, valueType, opts, def.strict)
	if err != nil || !refused {
		return nil, err
	}
	return &res, nil
}

// clearIndex drops the index the store holds under name, whose key range no
// other published index shares. The clear is staged in the update's batch,
// as the entries the update itself wrote are.
func (s *PebbleStateMachine) clearIndex(batch *pebble.Batch, adm *pebbleStorage.Admission, name string) error {
	if err := admittedIndex(s.indexes[name], adm, batch).Clear(); err != nil {
		return err
	}
	s.noteDropped(batch, name)
	return s.unpublishIndex(batch, name)
}

// unpublishIndex withdraws the index the store holds under name, whose
// entries the update has cleared. The index is closed only once the update
// has committed: a refused update leaves it published with every entry. A
// value-ordered create recorded the definition in the index catalog; the
// record goes in the same batch, so a reopened store or a snapshot recovery
// never restores the index.
func (s *PebbleStateMachine) unpublishIndex(batch *pebble.Batch, name string) error {
	if err := deleteCatalogRecord(batch, name); err != nil {
		return err
	}
	idx := s.indexes[name]
	restore := s.indexDefinitionRestore(name)
	s.forgetIndex(name)
	s.stageIndexChange(restore, func() { _ = idx.Close() })
	return nil
}

// replacementPath decides where a replacement that clears the key range of
// index name (the root of rangeSharers) builds its entries: staged in the
// update batch (inBatch), or committed ahead of it in bounded chunks, over a
// backup of the entries it replaces when there are any (inPlace). Every path reads the same records and leaves the same entries.
//
// The batch holds the build of a strict create, whose crash or failed commit
// leaves nothing of it (go-qrdb#2633); of a create whose key range overlaps
// that of a strict one in the same Update, so the two keep their order there
// (go-qrdb#2677); and of one whose range overlaps a drop or a clear staged
// earlier in the same Update (the drop of "a" covers the entries of "a:b"),
// so those deletions come before the rebuilt entries and never erase them.
//
// Any other that replaces an index (held), or whose key range committed
// storage already holds entries under (an index created without a catalog
// record, absent from s.indexes after a reopen), builds in place when
// nothing of its Update stands in the way (replacesInPlace), so the memory
// it holds stays bounded however many records it indexes, and in the batch
// otherwise. A create of a name nothing is stored under has nothing to back
// up.
func (s *PebbleStateMachine) replacementPath(batch *pebble.Batch, adm *pebbleStorage.Admission, name string, held, strict bool) (inBatch, inPlace bool, err error) {
	if strict || s.replacementOverlaps(name) || s.stagedClearOverlaps(batch, name) {
		return true, false, nil
	}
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

// refillInBatch stages, in batch, the clear of root's key range and the
// entries of members, after the writes the Update made before it. The entries
// it replaces stay in storage, published, until the Update commits. failed
// names the sharers left without entries (refillMembers).
func (s *PebbleStateMachine) refillInBatch(batch *pebble.Batch, adm *pebbleStorage.Admission, root string, members []rangeMember) (failed map[string]bool, err error) {
	start, end := pebbleindex.KeyRange(root)
	clearRange := func() error {
		if err := adm.Readable(); err != nil {
			return err
		}
		if err := adm.Writable(); err != nil {
			return err
		}
		return batch.DeleteRange(start, end, nil)
	}
	if err := clearRange(); err != nil {
		return nil, err
	}
	s.noteDropped(batch, root)
	return refillMembers(members, adm, clearRange, func(m rangeMember) error {
		bound, ok := indexbatch.Bind(m.idx, batch)
		if !ok {
			return &indexBindError{Name: m.create.name}
		}
		view := admittedIndex(bound, adm, batch)
		return s.backfillEntries(batch, view.Put, m.create.fieldName, m.create.scope, adm, m.strict, m.uniqueStrict)
	})
}

// refillInChunks commits the entries of members to storage ahead of the
// Update, in chunks of backfillChunkKeys, so the memory a replacement holds
// stays bounded however many records it indexes. The key range of root is
// first cleared, of the entries a create applied again finds there, or, in
// place, of the entries it replaces once they are copied to their backup
// (beginIndexReplace). The clear and the build's marker commit together:
// until the Update that publishes the indexes deletes the marker, a reopen
// finds the build unpublished and undoes it (recoverAbandonedBuilds). The
// chunks are visible in storage before that, so a refill that fails abandons
// them (abandonBuild). failed names the sharers left without entries
// (refillMembers).
func (s *PebbleStateMachine) refillInChunks(batch *pebble.Batch, adm *pebbleStorage.Admission, root string, members []rangeMember, inPlace bool) (failed map[string]bool, err error) {
	if err := adm.Writable(); err != nil {
		return nil, err
	}
	start, end := pebbleindex.KeyRange(root)
	if inPlace {
		// Direct calls to the replaced indexes stay out of the range from
		// here until the replacement publishes or is put back.
		s.replacing.hold(root)
		if begun, err := beginIndexReplace(s.db, adm, root); err != nil {
			if begun {
				s.abandonBuild(root, adm)
			} else {
				s.replacing.release(root)
			}
			return nil, err
		}
		// A later create of the update whose key range overlaps this one
		// stages its build in the batch, as after a drop.
		s.noteDropped(batch, root)
	} else if err := beginIndexBuild(s.db, root, start, end); err != nil {
		return nil, err
	}
	failed, err = refillMembers(members, adm, func() error {
		return commitIndexBuildBatch(s.db, adm, pebble.NoSync, func(b *pebble.Batch) error {
			return b.DeleteRange(start, end, nil)
		})
	}, func(m rangeMember) error {
		chunks := &backfillChunks{db: s.db, idx: m.idx, adm: adm, update: batch}
		defer chunks.close()
		if err := s.backfillEntries(batch, chunks.put, m.create.fieldName, m.create.scope, adm, m.strict, m.uniqueStrict); err != nil {
			return err
		}
		if err := chunks.flush(); err != nil {
			return &backfillChunkError{Err: err}
		}
		return nil
	})
	if err != nil {
		s.abandonBuild(root, adm)
	}
	return failed, err
}

// refillMembers runs fill for each of members, whose key range the caller
// has cleared, and returns the names of the sharers whose fill failed. The
// members' entries lie among each other, and one key can be an entry of two
// of them, so a failed fill cannot be taken back alone: clearRange empties
// the range again and the members left are filled from the start.
//
// The failure of the index a create names ends the refill, and so does one
// that is not the sharer's own: a refusal of the seal, or a chunk that did
// not commit.
func refillMembers(members []rangeMember, adm *pebbleStorage.Admission, clearRange func() error, fill func(m rangeMember) error) (failed map[string]bool, err error) {
	for i := 0; i < len(members); i++ {
		m := members[i]
		if failed[m.create.name] {
			continue
		}
		err := fill(m)
		if err == nil {
			continue
		}
		var sealed *pebbleStorage.SealedError
		var chunk *backfillChunkError
		if !m.sharer || errors.As(err, &sealed) || errors.As(err, &chunk) {
			return nil, err
		}
		if sealErr := adm.Readable(); sealErr != nil {
			return nil, sealErr
		}
		slog.Error("pebble: refill of an index sharing a replaced key range failed; index withdrawn",
			"index", m.create.name, "error", err)
		if failed == nil {
			failed = make(map[string]bool)
		}
		failed[m.create.name] = true
		if err := clearRange(); err != nil {
			return nil, err
		}
		i = -1
	}
	return failed, nil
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
// Recording a name changes only where entries are written: every create
// reads the batch over committed storage, so it reaches the same index
// either way.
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
