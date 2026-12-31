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

package mvcc

import (
	"bytes"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// StoredRevision returns the revision a record stored beneath the MVCC
// engine carries: a data or revision-index key's own revision, or the value
// of the revision counter or of a compaction floor. carries is false for a
// record of any other kind. A record that should carry a revision but whose
// revision cannot be read is an error, never "carries none": an import that
// skipped it would set the revision counter too low.
func StoredRevision(key, value []byte) (rev int64, carries bool, err error) {
	if len(key) == 0 {
		return 0, false, nil
	}
	switch {
	case key[0] == prefixData:
		_, rev, err = DecodeDataKey(key)
	case key[0] == prefixRevIndex:
		rev, _, err = DecodeRevIndexKey(key)
	case key[0] == prefixCompact, bytes.Equal(key, RevisionKey()), bytes.Equal(key, NodeCompactionFloorKey()):
		// A compaction floor names a revision the source had reached: a
		// restore that brings the floor in without the revision counter
		// (a database-only selection) must still raise the counter past
		// it, or the next write lands at or below the restored floor.
		rev, err = DecodeRevision(value)
	default:
		return 0, false, nil
	}
	if err == nil {
		err = checkRevision(rev)
	}
	if err != nil {
		return 0, false, &StoreError{Op: "read stored revision", Err: err}
	}
	return rev, true, nil
}

// checkRevision refuses a negative revision: the store issues none, so one
// read back is a corrupt record.
func checkRevision(rev int64) error {
	if rev < 0 {
		return &EncodingError{Reason: "revision is negative"}
	}
	return nil
}

// decodeStoredRevision decodes a persisted revision counter or floor, naming
// op in the error when it cannot be read.
func decodeStoredRevision(op string, value []byte) (int64, error) {
	rev, err := DecodeRevision(value)
	if err == nil {
		err = checkRevision(rev)
	}
	if err != nil {
		return 0, &StoreError{Op: op, Err: err}
	}
	return rev, nil
}

// stageHighestRevision sets key in batch to the largest of rev, the revision
// stg persists under key and the one batch already holds for it. The batch is
// read as well as the store, so two records staged for one key in one batch
// keep the higher, whichever comes last.
func stageHighestRevision(stg storage.Reader, batch storage.Batch, op string, key []byte, rev int64) error {
	if err := checkRevision(rev); err != nil {
		return &StoreError{Op: op, Err: err}
	}
	for _, r := range []storage.Reader{stg, batch} {
		held, err := r.Get(key)
		if err != nil {
			return &StoreError{Op: op, Err: err}
		}
		if held == nil {
			continue
		}
		cur, err := decodeStoredRevision(op, held)
		if err != nil {
			return err
		}
		rev = max(rev, cur)
	}
	if err := batch.Set(key, EncodeRevision(rev)); err != nil {
		return &StoreError{Op: op, Err: err}
	}
	return nil
}

// StageRevisionWatermark sets the revision counter in batch to the largest
// of highest, the counter persisted in stg and one batch already holds, so
// records imported in the same batch at revisions above the store's own
// counter never sit above it: once the batch is committed and ReloadRevision
// has run, the next revision the engine issues is greater than every one of
// them.
//
// The caller keeps every other write out of stg from this call until the
// batch is committed; a write between them would have its revision counter
// overwritten.
func StageRevisionWatermark(stg storage.Storage, batch storage.Batch, highest int64) error {
	return stageHighestRevision(stg, batch, "stage revision watermark", RevisionKey(), highest)
}

// ReloadRevision raises the store's revision and committed counters to the
// counter persisted in its storage, for records an import wrote beneath the
// running store. The counters never go back.
func (s *Store) ReloadRevision() error {
	val, err := s.storage.Get(RevisionKey())
	if err != nil {
		return &StoreError{Op: "reload revision", Err: err}
	}
	if val == nil {
		return nil
	}
	rev, err := decodeStoredRevision("reload revision", val)
	if err != nil {
		return err
	}
	for {
		cur := s.revision.Load()
		if rev <= cur || s.revision.CompareAndSwap(cur, rev) {
			break
		}
	}
	s.MarkCommitted(rev)
	return nil
}

// SelectionFloors reports, through emit, the compaction floors r holds that
// cover the keyspace prefixes of a selection, as floor records of those
// prefixes: a floor on a prefix within a selected prefix is carried as it
// is, and a floor on a prefix that covers a selected prefix (a shorter
// prefix, or the empty one) becomes that selected prefix's floor. Each
// selected prefix is a database's "<tenant>/<db>/" namespace, which the node
// floor never covers. Floors of other keyspaces and the node floor are not
// reported, so a restore of the selection never raises a floor outside it.
// Each prefix is reported once, at the highest floor covering it, in key
// order; on an error nothing is reported.
func SelectionFloors(r storage.Reader, prefixes [][]byte, emit func(key, value []byte)) error {
	const op = "read selection floors"
	iter := r.NewIterator(&storage.IteratorOptions{
		LowerBound: CompactionFloorLowerBound(),
		UpperBound: CompactionFloorUpperBound(),
	})
	defer func() { _ = iter.Close() }()

	floors := make(map[string]int64)
	raise := func(prefix []byte, rev int64) {
		if rev > floors[string(prefix)] {
			floors[string(prefix)] = rev
		}
	}
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		prefix, err := DecodeCompactionFloorKey(iter.Key())
		if err != nil {
			return &StoreError{Op: op, Err: err}
		}
		rev, err := decodeStoredRevision(op, iter.Value())
		if err != nil {
			return err
		}
		for _, sel := range prefixes {
			switch {
			case bytes.HasPrefix(prefix, sel):
				raise(prefix, rev)
			case bytes.HasPrefix(sel, prefix):
				raise(sel, rev)
			}
		}
	}
	if err := iter.Error(); err != nil {
		return &StoreError{Op: op, Err: err}
	}

	keys := make([]string, 0, len(floors))
	for p := range floors {
		keys = append(keys, p)
	}
	slices.Sort(keys)
	for _, p := range keys {
		emit(CompactionFloorKey([]byte(p)), EncodeRevision(floors[p]))
	}
	return nil
}

// StageCompactionFloor writes the compaction floor record key/value -- a
// prefix's floor or the node keyspace's -- into batch, raised to the floor
// stg persists or batch already holds under the same key, so an import never
// lowers a floor of the target. handled is false, and nothing is written,
// when key is not a floor record. The caller keeps other writes out as for
// StageRevisionWatermark.
func StageCompactionFloor(stg storage.Storage, batch storage.Batch, key, value []byte) (handled bool, err error) {
	const op = "stage compaction floor"
	if !bytes.HasPrefix(key, CompactionFloorLowerBound()) && !bytes.Equal(key, NodeCompactionFloorKey()) {
		return false, nil
	}
	rev, err := decodeStoredRevision(op, value)
	if err != nil {
		return true, err
	}
	return true, stageHighestRevision(stg, batch, op, key, rev)
}

// ReloadFloors raises the store's in-memory compaction floors -- of prefixes,
// of the node keyspace and of single keys -- to those persisted in storage,
// after an import wrote floors beneath the running store. A floor is never
// lowered: one the store published that storage does not yet hold stays.
func (s *Store) ReloadFloors() error {
	persisted := &Store{storage: s.storage}
	if err := persisted.loadFloors(); err != nil {
		return &StoreError{Op: "reload compaction floors", Err: err}
	}
	loaded := persisted.floors.Load()
	for {
		cur := s.floors.Load()
		next := cur
		for p, rev := range loaded.byPrefix {
			if rev > cur.byPrefix[p] {
				next = next.with([]byte(p), rev)
			}
		}
		if loaded.node > cur.node {
			next = next.withNode(loaded.node)
		}
		for k, rev := range loaded.byKey {
			if rev > cur.byKey[k] {
				next = next.withKey([]byte(k), rev)
			}
		}
		if next == cur || s.floors.CompareAndSwap(cur, next) {
			return nil
		}
	}
}
