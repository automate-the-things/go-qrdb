package mvcc

import (
	"bytes"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// StoredRevision returns the revision a record stored beneath the MVCC
// engine carries: a data or revision-index key's own revision, or the value
// of the revision counter key. Any other record carries none (false).
func StoredRevision(key, value []byte) (int64, bool) {
	if len(key) == 0 {
		return 0, false
	}
	switch {
	case key[0] == prefixData:
		_, rev, err := DecodeDataKey(key)
		return rev, err == nil
	case key[0] == prefixRevIndex:
		rev, _, err := DecodeRevIndexKey(key)
		return rev, err == nil
	case len(key) == 1 && key[0] == prefixRevision:
		rev, err := DecodeRevision(value)
		return rev, err == nil
	case key[0] == prefixCompact, len(key) == 1 && key[0] == prefixNodeComp:
		// A compaction floor names a revision the source had reached: a
		// restore that brings the floor in without the revision counter
		// (a database-only selection) must still raise the counter past
		// it, or the next write lands at or below the restored floor.
		rev, err := DecodeRevision(value)
		return rev, err == nil
	}
	return 0, false
}

// StageRevisionWatermark sets the revision counter in batch to the larger
// of the counter persisted in stg and highest, so records imported in the
// same batch at revisions above the store's own counter never sit above it:
// the next revision the engine issues is greater than every one of them.
func StageRevisionWatermark(stg storage.Storage, batch storage.Batch, highest int64) error {
	persisted, err := stg.Get(RevisionKey())
	if err != nil {
		return &StoreError{Op: "load revision", Err: err}
	}
	if persisted != nil {
		rev, derr := DecodeRevision(persisted)
		if derr != nil {
			return derr
		}
		if rev > highest {
			highest = rev
		}
	}
	return batch.Set(RevisionKey(), EncodeRevision(highest))
}

// ReloadRevision raises the store's revision and committed counters to the
// counter persisted in its storage, for records an import wrote beneath the
// running store. The counters never go back.
func (s *Store) ReloadRevision() error {
	val, err := s.storage.Get(RevisionKey())
	if err != nil {
		return &StoreError{Op: "load revision", Err: err}
	}
	if val == nil {
		return nil
	}
	rev, err := DecodeRevision(val)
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
// prefix, or the empty one) becomes that selected prefix's floor. Floors of
// other keyspaces and the node floor (keys outside every database namespace)
// are not reported, so a restore of the selection never raises a floor
// outside it. Each prefix is reported once, at the highest floor covering it.
func SelectionFloors(r storage.Reader, prefixes [][]byte, emit func(key, value []byte)) error {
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
			return err
		}
		rev, err := DecodeRevision(iter.Value())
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
		return &StoreError{Op: "load compaction floors", Err: err}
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

// StageCompactionFloor writes the compaction floor record key/value into
// batch, raised to the floor stg already persists for the same prefix, so an
// import never lowers a floor of the target. handled is false, and nothing is
// written, when key is not a prefix floor record.
func StageCompactionFloor(stg storage.Storage, batch storage.Batch, key, value []byte) (handled bool, err error) {
	if _, derr := DecodeCompactionFloorKey(key); derr != nil {
		return false, nil
	}
	rev, err := DecodeRevision(value)
	if err != nil {
		return true, err
	}
	persisted, err := stg.Get(key)
	if err != nil {
		return true, &StoreError{Op: "load compaction floor", Err: err}
	}
	if persisted != nil {
		cur, derr := DecodeRevision(persisted)
		if derr != nil {
			return true, derr
		}
		if cur > rev {
			rev = cur
		}
	}
	return true, batch.Set(key, EncodeRevision(rev))
}

// ReloadFloors raises the store's in-memory compaction floors to those
// persisted in storage, after an import wrote floors beneath the running
// store. A floor is never lowered: one the store published that storage does
// not yet hold stays.
func (s *Store) ReloadFloors() error {
	persisted := &Store{storage: s.storage}
	if err := persisted.loadFloors(); err != nil {
		return err
	}
	loaded := persisted.floors.Load()
	for {
		cur := s.floors.Load()
		next := cur
		for p, rev := range loaded.byPrefix {
			if old, ok := cur.byPrefix[p]; !ok || rev > old {
				next = next.with([]byte(p), rev)
			}
		}
		if loaded.node > cur.node {
			next = next.withNode(loaded.node)
		}
		if next == cur || s.floors.CompareAndSwap(cur, next) {
			return nil
		}
	}
}
