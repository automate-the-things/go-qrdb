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
	"errors"
	"sort"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// Store is a multi-version concurrency control engine backed by storage.Storage.
// It maintains versioned key-value pairs with revision metadata, supporting
// point-in-time reads, range queries, and compaction of old revisions.
//
// Reads come in two flavours. The plain methods (Get, Range, ScanChanges) read
// committed storage and are what external, linearizable readers use. The
// *InBatch methods take the storage.Batch a Raft apply loop is filling and read
// through it, so an entry observes the writes of every earlier entry in the
// same apply batch. The distinction matters because the apply loop packs a
// variable, timing-dependent number of entries into one batch: an apply-path
// read that went to committed storage would make the packing observable, and
// two replicas that packed the same log differently would reach different
// states. The reader is threaded through as a parameter rather than stashed on
// the Store because Lookup reads the Store concurrently with Update.
//
// Thread safety: The underlying storage.Storage implementation handles its own
// internal synchronization. The atomic revision counter is lock-free.
type Store struct {
	storage  storage.Storage
	revision atomic.Int64
	// committed is the highest revision whose writes have committed to
	// storage. revision runs ahead of it while an apply batch is open: the
	// batch assigns revisions as it goes, and none of them is readable until
	// the batch commits.
	committed atomic.Int64
	floors    atomic.Pointer[compactionFloors]
}

// New creates a new MVCC store backed by the given storage.Storage instance.
// The store loads the current revision and the compaction floors from the
// storage if they exist.
func New(store storage.Storage) (*Store, error) {
	s := &Store{storage: store}
	if err := s.loadRevision(); err != nil {
		return nil, err
	}
	if err := s.loadFloors(); err != nil {
		return nil, err
	}
	return s, nil
}

// loadRevision reads the persisted revision counter from storage.
func (s *Store) loadRevision() error {
	val, err := s.storage.Get(RevisionKey())
	if err != nil {
		return &StoreError{Op: "load revision", Err: err}
	}
	if val == nil {
		return nil // Fresh database, revision starts at 0.
	}

	rev, err := DecodeRevision(val)
	if err != nil {
		return err
	}
	s.revision.Store(rev)
	s.committed.Store(rev)
	return nil
}

// loadFloors reads every persisted compaction floor from storage.
func (s *Store) loadFloors() error {
	iter := s.storage.NewIterator(&storage.IteratorOptions{
		LowerBound: CompactionFloorLowerBound(),
		UpperBound: CompactionFloorUpperBound(),
	})
	defer func() { _ = iter.Close() }()

	floors := emptyFloors
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		prefix, err := DecodeCompactionFloorKey(iter.Key())
		if err != nil {
			return err
		}
		rev, err := DecodeRevision(iter.Value())
		if err != nil {
			return err
		}
		floors = floors.with(prefix, rev)
	}
	if err := iter.Error(); err != nil {
		return &StoreError{Op: "load compaction floors", Err: err}
	}
	nodeFloor, err := s.storage.Get(NodeCompactionFloorKey())
	if err != nil {
		return &StoreError{Op: "load node compaction floor", Err: err}
	}
	if nodeFloor != nil {
		rev, err := DecodeRevision(nodeFloor)
		if err != nil {
			return err
		}
		floors = floors.withNode(rev)
	}
	byKey, err := s.loadKeyFloors()
	if err != nil {
		return err
	}
	if len(byKey) > 0 {
		loaded := *floors
		loaded.byKey = byKey
		floors = &loaded
	}
	s.floors.Store(floors)
	return nil
}

// loadKeyFloors reads the persisted floor of every single key whose history
// was erased.
func (s *Store) loadKeyFloors() (map[string]int64, error) {
	iter := s.storage.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte{prefixKeyComp},
		UpperBound: []byte{prefixKeyComp + 1},
	})
	defer func() { _ = iter.Close() }()

	byKey := map[string]int64{}
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		rev, err := DecodeRevision(iter.Value())
		if err != nil {
			return nil, err
		}
		byKey[string(iter.Key()[1:])] = rev
	}
	if err := iter.Error(); err != nil {
		return nil, &StoreError{Op: "load key compaction floors", Err: err}
	}
	return byKey, nil
}

// nextRevision atomically increments and returns the next revision.
func (s *Store) nextRevision() int64 {
	return s.revision.Add(1)
}

// CurrentRevision returns the current global revision. While an apply batch
// is open it names revisions that batch has assigned but not yet committed;
// CommittedRevision is the bound for anything that reads storage.
func (s *Store) CurrentRevision() int64 {
	return s.revision.Load()
}

// CommittedRevision returns the highest revision whose writes have committed
// to storage: every change at or below it is visible to Get, Range and
// ScanChanges.
func (s *Store) CommittedRevision() int64 {
	return s.committed.Load()
}

// MarkCommitted records that every revision through rev has committed. The
// apply loop calls it once its batch commits and before it delivers that
// batch's watch notifications: a watch replay bounded by CommittedRevision
// then finds every revision at or below the bound in storage, and receives
// every one above it live. It never moves the watermark backward.
func (s *Store) MarkCommitted(rev int64) {
	for {
		cur := s.committed.Load()
		if rev <= cur || s.committed.CompareAndSwap(cur, rev) {
			return
		}
	}
}

// Put stores a key-value pair at a new revision. Returns the resulting
// KeyValue with full revision metadata.
func (s *Store) Put(key, value []byte, leaseID int64) (*service.KeyValue, error) {
	rev := s.nextRevision()

	batch := s.storage.Batch()
	defer func() { _ = batch.Close() }()

	// Read existing metadata for version tracking.
	var meta KeyMeta
	existingMeta, err := s.getMetadata(key)
	if err == nil {
		meta = *existingMeta
		meta.ModRevision = rev
		meta.Version++
		meta.LeaseID = leaseID
	} else {
		// New key.
		meta = KeyMeta{
			CreateRevision: rev,
			ModRevision:    rev,
			Version:        1,
			LeaseID:        leaseID,
		}
	}

	// Write data entry.
	dk := EncodeDataKey(key, rev)
	dv := EncodeValue(value)
	if err := batch.Set(dk, dv); err != nil {
		return nil, &StoreError{Op: "put data", Err: err}
	}

	// Write metadata.
	mk := EncodeMetaKey(key)
	if err := batch.Set(mk, EncodeMeta(&meta)); err != nil {
		return nil, &StoreError{Op: "put meta", Err: err}
	}

	// Persist revision counter.
	if err := batch.Set(RevisionKey(), EncodeRevision(rev)); err != nil {
		return nil, &StoreError{Op: "put revision", Err: err}
	}

	// Record the change in the revision index for watch replay.
	if err := s.setRevIndexInBatch(batch, rev, key, changePut, meta.CreateRevision, meta.Version, meta.LeaseID); err != nil {
		return nil, err
	}

	if err := batch.Commit(); err != nil {
		return nil, &StoreError{Op: "put commit", Err: err}
	}
	s.MarkCommitted(rev)

	return &service.KeyValue{
		Key:            key,
		Value:          value,
		CreateRevision: meta.CreateRevision,
		ModRevision:    meta.ModRevision,
		Version:        meta.Version,
		LeaseID:        meta.LeaseID,
	}, nil
}

// Get retrieves the latest value for a key from committed storage. Returns
// KeyNotFoundError if the key does not exist.
func (s *Store) Get(key []byte) (*service.KeyValue, error) {
	return s.GetFrom(s.storage, key)
}

// GetInBatch retrieves the latest value for a key as seen through batch: the
// batch's own uncommitted writes layered over committed storage. Apply-path
// handlers must use this rather than Get so a compare, an existence guard, or
// a previous-value read observes the entries already applied into the same
// batch.
func (s *Store) GetInBatch(batch storage.Batch, key []byte) (*service.KeyValue, error) {
	return s.GetFrom(batch, key)
}

// GetFrom retrieves the latest value for a key through r: live storage, an
// apply batch, or a storage snapshot a caller reads one consistent state from.
//
// It PROPAGATES the metadata read's error rather than reporting every failure
// as KeyNotFoundError. getMetadataFrom already distinguishes the two — absence
// is *KeyNotFoundError, a storage fault is *StoreError{Op: "get meta"} — and
// collapsing them told an apply-path existence guard that a key it could not
// read was absent. On the conditional-put path that meant overwriting the
// holder and reporting ResultStored; in a replicated group, where the fault is
// LOCAL, it meant replicas deciding the same entry differently and diverging
// from an identical log.
//
// Callers testing for *KeyNotFoundError to mean "absent" are unaffected. A
// caller that only tests err != nil behaves exactly as before.
func (s *Store) GetFrom(r storage.Reader, key []byte) (*service.KeyValue, error) {
	meta, err := s.getMetadataFrom(r, key)
	if err != nil {
		return nil, err
	}

	value, err := s.getDataAtRevisionFrom(r, key, meta.ModRevision)
	if err != nil {
		return nil, err
	}

	return &service.KeyValue{
		Key:            key,
		Value:          value,
		CreateRevision: meta.CreateRevision,
		ModRevision:    meta.ModRevision,
		Version:        meta.Version,
		LeaseID:        meta.LeaseID,
	}, nil
}

// GetAtRevision retrieves the value of a key at a specific revision.
// Returns RevisionCompactedError if the revision is at or below the
// compaction floor covering key, or RevisionNotFoundError if no version
// exists at or before the requested revision.
func (s *Store) GetAtRevision(key []byte, revision int64) (*service.KeyValue, error) {
	return s.GetAtRevisionFrom(s.storage, key, revision)
}

// GetAtRevisionFrom is GetAtRevision read through r.
func (s *Store) GetAtRevisionFrom(r storage.Reader, key []byte, revision int64) (*service.KeyValue, error) {
	compacted := s.CompactedRevisionForKey(key)
	if revision > 0 && revision <= compacted {
		return nil, &RevisionCompactedError{
			Requested: revision,
			Compacted: compacted,
		}
	}

	// Find the data entry at or before the requested revision.
	kv, err := s.findAtRevisionFrom(r, key, revision)
	// A compaction that committed between the floor check above and the read
	// may have removed the entry the read was looking for, so an answer --
	// absent above all -- is only good if the floor still admits revision.
	if refused := s.refusedAfterRead(key, nil, revision); refused != nil {
		return nil, refused
	}
	if err != nil {
		return nil, err
	}

	return kv, nil
}

// refusedAfterRead re-checks the compaction floor covering [start, end) (the
// single key start when end is nil) after a read at revision, and returns the
// *RevisionCompactedError the read must answer when a compaction moved the
// floor to or past revision while it ran. A compaction publishes its floor
// before its deletions become visible, so a read that observed a deletion
// observes the floor here.
func (s *Store) refusedAfterRead(start, end []byte, revision int64) error {
	if revision <= 0 {
		return nil
	}
	if floor := s.rangeFloor(start, end); revision <= floor {
		return &RevisionCompactedError{Requested: revision, Compacted: floor}
	}
	return nil
}

// Delete removes a key by writing a tombstone at a new revision.
// Returns the previous KeyValue state. Returns KeyNotFoundError if
// the key does not exist.
func (s *Store) Delete(key []byte) (*service.KeyValue, error) {
	meta, err := s.getMetadata(key)
	if err != nil {
		return nil, &KeyNotFoundError{Key: string(key)}
	}

	// Read the current value for the return.
	prevValue, err := s.getDataAtRevision(key, meta.ModRevision)
	if err != nil {
		return nil, err
	}

	rev := s.nextRevision()
	batch := s.storage.Batch()
	defer func() { _ = batch.Close() }()

	// Write tombstone data entry.
	dk := EncodeDataKey(key, rev)
	if err := batch.Set(dk, EncodeTombstone()); err != nil {
		return nil, &StoreError{Op: "delete data", Err: err}
	}

	// Remove metadata (key is no longer "live").
	mk := EncodeMetaKey(key)
	if err := batch.Delete(mk); err != nil {
		return nil, &StoreError{Op: "delete meta", Err: err}
	}

	// Persist revision counter.
	if err := batch.Set(RevisionKey(), EncodeRevision(rev)); err != nil {
		return nil, &StoreError{Op: "delete revision", Err: err}
	}

	// Record the change in the revision index for watch replay. A delete event's
	// KV carries only the key and its mod revision, so create/version/lease are 0.
	if err := s.setRevIndexInBatch(batch, rev, key, changeDelete, 0, 0, 0); err != nil {
		return nil, err
	}

	if err := batch.Commit(); err != nil {
		return nil, &StoreError{Op: "delete commit", Err: err}
	}
	s.MarkCommitted(rev)

	return &service.KeyValue{
		Key:            key,
		Value:          prevValue,
		CreateRevision: meta.CreateRevision,
		ModRevision:    meta.ModRevision,
		Version:        meta.Version,
		LeaseID:        meta.LeaseID,
	}, nil
}

// Range returns all key-value pairs in the range [start, end), the number
// of matched keys, and the MVCC revision the read was performed at. If end
// is nil, only the key matching start is considered.
//
// The returned count is distinct from the returned revision: count is the
// number of matched keys (when RangeOptions.CountOnly is set, every match is
// counted regardless of any Limit; otherwise count reflects the number of
// returned results, capped by Limit if set). revision is always the store's
// committed MVCC revision at the time of the read (or the store's committed
// revision when a historical RangeOptions.Revision was requested — the
// revision the scan targeted is available via that option, not this return
// value). Range reads committed storage, so it answers at CommittedRevision,
// never at a revision an open apply batch has claimed: a caller resuming a
// watch from that revision + 1 would skip the batch's changes for good.
//
// When RangeOptions.SortOrder/SortTarget request a non-default ordering, all
// matches are collected before sorting so that Limit is applied to the
// sorted result set rather than to whatever order the underlying storage
// iterator happens to produce.
func (s *Store) Range(start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return s.RangeFrom(s.storage, s.CommittedRevision(), start, end, opts...)
}

// RangeInBatch is Range as seen through batch: it includes the keys written by
// earlier entries in the same apply batch and excludes the ones they deleted.
// Apply-path handlers that scan (index backfill, for example) must use it, or
// the state they derive would depend on how the apply loop grouped the log.
// It answers at the apply counter, CurrentRevision, which covers the batch's
// own writes.
func (s *Store) RangeInBatch(batch storage.Batch, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return s.RangeFrom(batch, s.CurrentRevision(), start, end, opts...)
}

// RangeInBatchAt is RangeInBatch read at rev rather than the store's current
// revision. A transaction stages its writes at CurrentRevision()+1 before
// SetRevision publishes it, so a read in the same transaction passes that
// revision to see the writes staged before it.
func (s *Store) RangeInBatchAt(batch storage.Batch, rev int64, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return s.RangeFrom(batch, rev, start, end, opts...)
}

// EachInBatchAt visits the keys live at rev in [start, end) through batch,
// as RangeInBatchAt reads them, one at a time, and stops at the first visit
// that returns false. A visit sees the key's metadata (version, create and
// mod revision, lease) and its value only when withValue is set. Keys are
// visited in the metadata namespace's (length, key) order. Nothing is
// collected: the store holds one key at a time, however many lie in the
// range. As for RangeInBatchAt, a key deleted since rev is not found. A caller that needs only the current state uses EachLiveInBatch,
// which searches no history.
func (s *Store) EachInBatchAt(batch storage.Batch, rev int64, start, end []byte, withValue bool, visit func(*service.KeyValue) bool) error {
	iter := batch.NewIterator(&storage.IteratorOptions{LowerBound: MetaLowerBound(), UpperBound: MetaUpperBound()})
	defer func() { _ = iter.Close() }()
	var readErr error
	scanErr := ForEachMetaKeyInRange(iter, start, end, func(userKey []byte) bool {
		kv, err := s.findEntryAtRevisionFrom(batch, userKey, rev, withValue)
		if err != nil {
			if absentAtRevision(err) {
				return true // The key does not exist at this revision.
			}
			readErr = err
			return false
		}
		return visit(kv)
	})
	if scanErr != nil {
		return &StoreError{Op: "range scan", Err: scanErr}
	}
	return readErr
}

// EachLiveInBatch visits the keys live in batch's current state in
// [start, end), one at a time, and stops at the first visit that returns
// false. It reads each key's live metadata record (version, create and mod
// revision, lease) directly, and its value only when withValue is set, so a
// metadata compare fetches no value. It answers the current state alone:
// a deleted key has no metadata record, so no past revision can be read
// through it. Keys are visited in the metadata namespace's (length, key)
// order, not in key order; a caller that needs key order reads RangeInBatch.
// Nothing is collected: the store holds one key at a time, however many lie
// in the range.
func (s *Store) EachLiveInBatch(batch storage.Batch, start, end []byte, withValue bool, visit func(*service.KeyValue) bool) error {
	iter := batch.NewIterator(&storage.IteratorOptions{LowerBound: MetaLowerBound(), UpperBound: MetaUpperBound()})
	defer func() { _ = iter.Close() }()
	var readErr error
	scanErr := ForEachMetaKeyInRange(iter, start, end, func(userKey []byte) bool {
		meta, err := s.getMetadataFrom(batch, userKey)
		if err != nil {
			var notFound *KeyNotFoundError
			if errors.As(err, &notFound) {
				return true // Deleted since the scan reached it.
			}
			readErr = err
			return false
		}
		kv := &service.KeyValue{
			Key:            bytes.Clone(userKey),
			CreateRevision: meta.CreateRevision,
			ModRevision:    meta.ModRevision,
			Version:        meta.Version,
			LeaseID:        meta.LeaseID,
		}
		if withValue {
			value, err := s.getDataAtRevisionFrom(batch, userKey, meta.ModRevision)
			if err != nil {
				readErr = err
				return false
			}
			kv.Value = value
		}
		return visit(kv)
	})
	if scanErr != nil {
		return &StoreError{Op: "range scan", Err: scanErr}
	}
	return readErr
}

// RangeFrom implements Range against an arbitrary reader. currentRev is the
// newest revision r can see: the read's default target and the revision it
// reports. A caller reading a storage snapshot passes the revision committed
// when the snapshot was taken, so the metadata it enumerates and the revision
// it treats as current describe the same state.
func (s *Store) RangeFrom(r storage.Reader, currentRev int64, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	ro := service.ApplyRangeOptions(opts)

	targetRev := currentRev
	if ro.Revision > 0 {
		compacted := s.rangeFloor(start, end)
		if ro.Revision <= compacted {
			return nil, 0, 0, &RevisionCompactedError{
				Requested: ro.Revision,
				Compacted: compacted,
			}
		}
		targetRev = ro.Revision
	}

	// Single key lookup if no end specified.
	if end == nil {
		kv, err := s.rangeGetSingle(r, start, targetRev, ro)
		if refused := s.refusedAfterRead(start, nil, ro.Revision); refused != nil {
			return nil, 0, 0, refused
		}
		if err != nil {
			// Key not found is not an error for range; a failed read is.
			if absentAtRevision(err) {
				return nil, 0, currentRev, nil
			}
			return nil, 0, 0, err
		}
		if ro.CountOnly {
			return nil, 1, currentRev, nil
		}
		var resultBytes int64
		if tooLarge := resultBytesCrossed(&resultBytes, kv, ro.MaxResultBytes); tooLarge != nil {
			return nil, 0, 0, tooLarge
		}
		return []*service.KeyValue{kv}, 1, currentRev, nil
	}

	if ro.Page != nil && !ro.CountOnly {
		return s.rangePageFrom(r, currentRev, targetRev, start, end, ro)
	}

	// A non-default sort request requires the full match set before Limit is
	// applied, since Limit must select from the SORTED order, not from
	// whatever order the storage iterator produces.
	sorting := ro.SortOrder != service.SortNone || ro.SortTarget != service.SortByKey

	// The keys to answer for. At the current revision they are the
	// metadata keys in [start, end) -- exactly the live keys. At a past
	// revision they are every key with a data entry in [start, end): the
	// metadata holds the CURRENT keys only, so a key deleted since the
	// revision would be missed. Both enumerations seek once per key length
	// rather than walking the namespace (ForEachMetaKeyInRange).
	historical := targetRev < currentRev
	bounds := &storage.IteratorOptions{LowerBound: MetaLowerBound(), UpperBound: MetaUpperBound()}
	forEachKey := ForEachMetaKeyInRange
	if historical {
		bounds = &storage.IteratorOptions{LowerBound: []byte{prefixData}, UpperBound: []byte{prefixData + 1}}
		forEachKey = forEachDataKeyInRange
	}
	iter := r.NewIterator(bounds)
	defer func() { _ = iter.Close() }()

	var results []*service.KeyValue
	var count int64
	// resultBytes is the key and value bytes collected so far, counted
	// against ro.MaxResultBytes.
	var resultBytes int64
	// readErr is the first failed key read, or the result that crossed
	// ro.MaxResultBytes; it ends the scan, since leaving the key out would
	// answer a range that omits an existing key.
	var readErr error

	scanErr := forEachKey(iter, start, end, func(userKey []byte) bool {
		if ro.CountOnly && !historical {
			count++
			return true
		}

		kv, err := s.findAtRevisionFrom(r, userKey, targetRev)
		if err != nil {
			if absentAtRevision(err) {
				return true // The key does not exist at this revision.
			}
			readErr = err
			return false
		}
		if ro.CountOnly {
			count++
			return true
		}

		if ro.KeysOnly {
			kv.Value = nil
		}
		if tooLarge := resultBytesCrossed(&resultBytes, kv, ro.MaxResultBytes); tooLarge != nil {
			readErr = tooLarge
			return false
		}

		results = append(results, kv)
		count++

		return sorting || ro.Limit <= 0 || count < ro.Limit
	})

	if err := scanErr; err != nil {
		return nil, 0, 0, &StoreError{Op: "range scan", Err: err}
	}
	if refused := s.refusedAfterRead(start, end, ro.Revision); refused != nil {
		return nil, 0, 0, refused
	}
	if readErr != nil {
		return nil, 0, 0, readErr
	}

	if ro.CountOnly {
		return nil, count, currentRev, nil
	}

	if sorting {
		if err := sortKeyValues(results, ro.SortOrder, ro.SortTarget); err != nil {
			return nil, 0, 0, err
		}
		if ro.Limit > 0 && int64(len(results)) > ro.Limit {
			results = results[:ro.Limit]
		}
		count = int64(len(results))
	}

	if results == nil {
		results = []*service.KeyValue{}
	}

	return results, count, currentRev, nil
}

// rangePageFrom answers one page of [start, end) at targetRev through r
// (service.WithPage). Every key in the range is counted, and the page's
// bounds, the sort and the limit are applied to the keys' metadata; the
// values of the page's keys alone are then loaded, through the same reader,
// so the page is one read at one revision and holds the values of its own
// keys, not of the range's. A sort by value reads the values of the range to
// order it and keeps those of the page.
func (s *Store) rangePageFrom(r storage.Reader, currentRev, targetRev int64, start, end []byte, ro service.RangeOptions) ([]*service.KeyValue, int64, int64, error) {
	page := ro.Page
	byValue := ro.SortTarget == service.SortByValue && !ro.KeysOnly
	sorting := ro.SortOrder != service.SortNone || ro.SortTarget != service.SortByKey

	// The keys are enumerated as RangeFrom enumerates them.
	historical := targetRev < currentRev
	bounds := &storage.IteratorOptions{LowerBound: MetaLowerBound(), UpperBound: MetaUpperBound()}
	forEachKey := ForEachMetaKeyInRange
	if historical {
		bounds = &storage.IteratorOptions{LowerBound: []byte{prefixData}, UpperBound: []byte{prefixData + 1}}
		forEachKey = forEachDataKeyInRange
	}
	iter := r.NewIterator(bounds)
	defer func() { _ = iter.Close() }()

	// held is the keys within the page's bounds, by their metadata. Without
	// a sort, the key past the limit closes it: every later key is only
	// counted.
	var held []*service.KeyValue
	var count int64
	var readErr error
	scanErr := forEachKey(iter, start, end, func(userKey []byte) bool {
		full := !sorting && page.Limit > 0 && int64(len(held)) > page.Limit
		if full && !historical {
			count++
			return true
		}
		kv, err := s.findEntryAtRevisionFrom(r, userKey, targetRev, byValue)
		if err != nil {
			if absentAtRevision(err) {
				return true // The key does not exist at this revision.
			}
			readErr = err
			return false
		}
		count++
		if !full && page.Holds(kv.ModRevision, kv.CreateRevision) {
			held = append(held, kv)
		}
		return true
	})
	if err := scanErr; err != nil {
		return nil, 0, 0, &StoreError{Op: "range scan", Err: err}
	}
	if refused := s.refusedAfterRead(start, end, ro.Revision); refused != nil {
		return nil, 0, 0, refused
	}
	if readErr != nil {
		return nil, 0, 0, readErr
	}

	if sorting {
		if err := sortKeyValues(held, ro.SortOrder, ro.SortTarget); err != nil {
			return nil, 0, 0, err
		}
	}
	answered := len(held)
	kept := answered
	if page.Limit > 0 && int64(answered) > page.Limit {
		// The key past the page says more keys lie past it.
		answered = int(page.Limit)
		kept = answered + 1
	}
	// A fresh slice, so the range's keys past the page, and a sort by
	// value's values with them, are not held by the answer.
	results := make([]*service.KeyValue, kept)
	copy(results, held[:kept])
	if kept > answered {
		results[answered].Value = nil
	}

	var resultBytes int64
	for i, kv := range results[:answered] {
		if !ro.KeysOnly && !byValue {
			loaded, err := s.findAtRevisionFrom(r, kv.Key, targetRev)
			if err != nil {
				return nil, 0, 0, err
			}
			results[i] = loaded
		}
		if tooLarge := resultBytesCrossed(&resultBytes, results[i], ro.MaxResultBytes); tooLarge != nil {
			return nil, 0, 0, tooLarge
		}
	}
	if refused := s.refusedAfterRead(start, end, ro.Revision); refused != nil {
		return nil, 0, 0, refused
	}
	return results, count, currentRev, nil
}

// resultBytesCrossed adds kv's key and value bytes to *total and reports a
// *service.RangeResultTooLargeError when the total passes limit. A limit of
// zero or less is no bound.
func resultBytesCrossed(total *int64, kv *service.KeyValue, limit int64) error {
	if limit <= 0 {
		return nil
	}
	*total += int64(len(kv.Key)) + int64(len(kv.Value))
	if *total > limit {
		return &service.RangeResultTooLargeError{Limit: limit, Read: *total}
	}
	return nil
}

// sortKeyValues sorts results in place according to target, in ascending
// order unless order is service.SortDescend. Sorting is stable so that
// keys comparing equal on target retain their relative scan order. Returns
// an UnsupportedSortTargetError for a target value outside the range
// service.SortTarget defines, rather than silently leaving results
// unsorted.
func sortKeyValues(results []*service.KeyValue, order service.SortOrder, target service.SortTarget) error {
	less, err := sortLessFunc(results, target)
	if err != nil {
		return err
	}
	if order == service.SortDescend {
		asc := less
		less = func(i, j int) bool { return asc(j, i) }
	}
	sort.SliceStable(results, less)
	return nil
}

// sortLessFunc returns the ascending less-than comparator for target over
// results.
func sortLessFunc(results []*service.KeyValue, target service.SortTarget) (func(i, j int) bool, error) {
	switch target {
	case service.SortByKey:
		return func(i, j int) bool {
			return bytes.Compare(results[i].Key, results[j].Key) < 0
		}, nil
	case service.SortByVersion:
		return func(i, j int) bool {
			return results[i].Version < results[j].Version
		}, nil
	case service.SortByCreateRevision:
		return func(i, j int) bool {
			return results[i].CreateRevision < results[j].CreateRevision
		}, nil
	case service.SortByModRevision:
		return func(i, j int) bool {
			return results[i].ModRevision < results[j].ModRevision
		}, nil
	case service.SortByValue:
		return func(i, j int) bool {
			return bytes.Compare(results[i].Value, results[j].Value) < 0
		}, nil
	default:
		return nil, &UnsupportedSortTargetError{Target: target}
	}
}

// rangeFloor returns the compaction floor a Range over start and end is
// checked against: the floor covering the single key start when end is nil
// (Range's single-key form), otherwise every floor [start, end) overlaps.
func (s *Store) rangeFloor(start, end []byte) int64 {
	if end == nil {
		return s.CompactedRevisionForKey(start)
	}
	return s.CompactedRevisionForRange(start, end)
}

// PutInBatch writes a key-value pair into the given storage.Batch
// at the specified revision. Used by the state machine to apply MVCC
// operations within a Raft entry batch. Returns the resulting KeyValue.
//
// The version/create-revision lookup reads through batch, so a key written
// twice within one apply batch gets Version 2 and keeps its original
// CreateRevision — the same metadata it would have if each entry had been
// applied in its own batch.
func (s *Store) PutInBatch(batch storage.Batch, key, value []byte, leaseID int64, rev int64) (*service.KeyValue, error) {
	// Read existing metadata for version tracking.
	var meta KeyMeta
	existingMeta, err := s.getMetadataFrom(batch, key)
	if err == nil {
		meta = *existingMeta
		meta.ModRevision = rev
		meta.Version++
		meta.LeaseID = leaseID
	} else {
		meta = KeyMeta{
			CreateRevision: rev,
			ModRevision:    rev,
			Version:        1,
			LeaseID:        leaseID,
		}
	}

	// Write data entry.
	dk := EncodeDataKey(key, rev)
	dv := EncodeValue(value)
	if err := batch.Set(dk, dv); err != nil {
		return nil, &StoreError{Op: "batch put data", Err: err}
	}

	// Write metadata.
	mk := EncodeMetaKey(key)
	if err := batch.Set(mk, EncodeMeta(&meta)); err != nil {
		return nil, &StoreError{Op: "batch put meta", Err: err}
	}

	// Record the change in the revision index within the same batch.
	if err := s.setRevIndexInBatch(batch, rev, key, changePut, meta.CreateRevision, meta.Version, meta.LeaseID); err != nil {
		return nil, err
	}

	return &service.KeyValue{
		Key:            key,
		Value:          value,
		CreateRevision: meta.CreateRevision,
		ModRevision:    rev,
		Version:        meta.Version,
		LeaseID:        meta.LeaseID,
	}, nil
}

// DeleteInBatch writes a tombstone for a key in the given storage.Batch
// at the specified revision. Used by the state machine. Returns the
// previous KeyValue, or nil if the key didn't exist.
func (s *Store) DeleteInBatch(batch storage.Batch, key []byte, rev int64) (*service.KeyValue, error) {
	// A storage fault reading the previous value is returned, not taken as
	// "no previous value": the caller retracts the previous value's index
	// entries, and a replica that skipped that on a LOCAL fault would diverge
	// from peers applying the same entry (see GetFrom). Absence is still
	// "no previous value".
	var prevKV *service.KeyValue
	var storeErr *StoreError
	meta, err := s.getMetadataFrom(batch, key)
	if errors.As(err, &storeErr) {
		return nil, err
	}
	if err == nil {
		prevValue, err := s.getDataAtRevisionFrom(batch, key, meta.ModRevision)
		if errors.As(err, &storeErr) {
			return nil, err
		}
		if err == nil {
			prevKV = &service.KeyValue{
				Key:            key,
				Value:          prevValue,
				CreateRevision: meta.CreateRevision,
				ModRevision:    meta.ModRevision,
				Version:        meta.Version,
				LeaseID:        meta.LeaseID,
			}
		}
	}

	// Write tombstone.
	dk := EncodeDataKey(key, rev)
	if err := batch.Set(dk, EncodeTombstone()); err != nil {
		return nil, &StoreError{Op: "batch delete data", Err: err}
	}

	// Remove metadata.
	mk := EncodeMetaKey(key)
	if err := batch.Delete(mk); err != nil {
		return nil, &StoreError{Op: "batch delete meta", Err: err}
	}

	// Record the change in the revision index within the same batch. A delete
	// event's KV carries only the key and its mod revision, so create/version/
	// lease are 0.
	if err := s.setRevIndexInBatch(batch, rev, key, changeDelete, 0, 0, 0); err != nil {
		return nil, err
	}

	return prevKV, nil
}

// SetRevision updates the revision counter. Used by the state machine
// when applying entries that carry pre-assigned revisions.
func (s *Store) SetRevision(rev int64) {
	s.revision.Store(rev)
}

// Storage returns the underlying storage.Storage instance.
func (s *Store) Storage() storage.Storage {
	return s.storage
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// getMetadata reads the current metadata for a key from committed storage.
func (s *Store) getMetadata(key []byte) (*KeyMeta, error) {
	return s.getMetadataFrom(s.storage, key)
}

// getMetadataFrom reads the current metadata for a key through r.
func (s *Store) getMetadataFrom(r storage.Reader, key []byte) (*KeyMeta, error) {
	mk := EncodeMetaKey(key)
	val, err := r.Get(mk)
	if err != nil {
		return nil, &StoreError{Op: "get meta", Err: err}
	}
	if val == nil {
		return nil, &KeyNotFoundError{Key: string(key)}
	}

	return DecodeMeta(val)
}

// getDataAtRevision reads the data value at an exact revision from committed
// storage.
func (s *Store) getDataAtRevision(key []byte, revision int64) ([]byte, error) {
	return s.getDataAtRevisionFrom(s.storage, key, revision)
}

// getDataAtRevisionFrom reads the data value at an exact revision through r.
func (s *Store) getDataAtRevisionFrom(r storage.Reader, key []byte, revision int64) ([]byte, error) {
	dk := EncodeDataKey(key, revision)
	val, err := r.Get(dk)
	if err != nil {
		return nil, &StoreError{Op: "get data", Err: err}
	}
	if val == nil {
		return nil, &RevisionNotFoundError{Key: string(key), Revision: revision}
	}

	value, isTombstone, err := DecodeValue(val)
	if err != nil {
		return nil, err
	}
	if isTombstone {
		return nil, &KeyNotFoundError{Key: string(key)}
	}

	// Return a defensive copy.
	cp := make([]byte, len(value))
	copy(cp, value)
	return cp, nil
}

// findAtRevisionFrom finds the data entry at or before the requested revision
// through r. Uses storage.Iterator's Seek with complement encoding to find the
// correct entry.
func (s *Store) findAtRevisionFrom(r storage.Reader, key []byte, revision int64) (*service.KeyValue, error) {
	return s.findEntryAtRevisionFrom(r, key, revision, true)
}

// findEntryAtRevisionFrom is findAtRevisionFrom; withValue false answers the
// key's metadata alone, without copying its value into the answer, so a
// caller holds no value it does not answer with.
func (s *Store) findEntryAtRevisionFrom(r storage.Reader, key []byte, revision int64, withValue bool) (*service.KeyValue, error) {
	prefix := DataKeyPrefix(key)
	upper := DataKeyUpperBound(key)
	seekKey := EncodeDataKey(key, revision)

	iter := r.NewIterator(&storage.IteratorOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	defer func() { _ = iter.Close() }()

	// Seek with complement encoding: complement(revision) seeks to the
	// first entry with complement >= complement(revision), which means
	// entryRevision <= revision (newest entry at or before requested revision).
	if !iter.Seek(seekKey) {
		if err := iter.Error(); err != nil {
			return nil, &StoreError{Op: "find at revision seek", Err: err}
		}
		return nil, &RevisionNotFoundError{Key: string(key), Revision: revision}
	}

	_, entryRev, err := DecodeDataKey(iter.Key())
	if err != nil {
		return nil, err
	}

	val := iter.Value()
	if err := iter.Error(); err != nil {
		return nil, &StoreError{Op: "find at revision value", Err: err}
	}

	value, isTombstone, err := DecodeValue(val)
	if err != nil {
		return nil, err
	}
	if isTombstone {
		return nil, &KeyNotFoundError{Key: string(key)}
	}

	// Read metadata for full KeyValue construction. If metadata doesn't
	// exist (key was deleted after this revision), construct partial metadata.
	// Any other failure is a failed read, not a deletion.
	meta, metaErr := s.getMetadataFrom(r, key)
	var notFound *KeyNotFoundError
	if metaErr != nil && !errors.As(metaErr, &notFound) {
		return nil, metaErr
	}
	var kv service.KeyValue
	if metaErr == nil {
		kv = service.KeyValue{
			Key:            key,
			CreateRevision: meta.CreateRevision,
			ModRevision:    entryRev,
			Version:        meta.Version,
			LeaseID:        meta.LeaseID,
		}
	} else {
		// Key was deleted; provide revision info from the data entry.
		kv = service.KeyValue{
			Key:            key,
			CreateRevision: entryRev,
			ModRevision:    entryRev,
			Version:        1,
		}
	}
	if withValue {
		kv.Value = make([]byte, len(value))
		copy(kv.Value, value)
	}

	return &kv, nil
}

// rangeGetSingle handles Range with nil end (single key lookup).
func (s *Store) rangeGetSingle(r storage.Reader, key []byte, targetRev int64, ro service.RangeOptions) (*service.KeyValue, error) {
	kv, err := s.findAtRevisionFrom(r, key, targetRev)
	if err != nil {
		return nil, err
	}
	if ro.KeysOnly {
		kv.Value = nil
	}
	return kv, nil
}

// absentAtRevision reports whether err, from findAtRevisionFrom, says the
// key has no live value at the revision, as opposed to a read that failed.
func absentAtRevision(err error) bool {
	var notFound *KeyNotFoundError
	var noRevision *RevisionNotFoundError
	return errors.As(err, &notFound) || errors.As(err, &noRevision)
}
