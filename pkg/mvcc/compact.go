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
	"encoding/binary"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// Per-prefix compaction
//
// A compaction is confined to one keyspace prefix: the "<tenant>/<database>/"
// namespace of a database on a shared store, or the empty prefix of a store
// that is one database's keyspace. There is no store-global compaction --
// one store serves many tenants, and a compaction that discarded every key's
// history would discard every tenant's.
// ---------------------------------------------------------------------------

// CompactionFloor returns the highest compaction floor covering prefix's
// keyspace from prefix itself or any prefix of it: the revision at or below
// which the history of every key beginning with prefix is gone.
func (s *Store) CompactionFloor(prefix []byte) int64 {
	return s.floors.Load().forKey(prefix)
}

// CompactedRevisionForKey returns the compaction floor covering key: a read
// of key at or below it is refused with *RevisionCompactedError.
func (s *Store) CompactedRevisionForKey(key []byte) int64 {
	return s.floors.Load().forKey(key)
}

// CompactedRevisionForRange returns the highest compaction floor whose
// keyspace overlaps [start, end); a nil end is unbounded above. A range read,
// watch replay or change scan over [start, end) at or below it is refused.
func (s *Store) CompactedRevisionForRange(start, end []byte) int64 {
	return s.floors.Load().forRange(start, end)
}

// CompactedRevisionForPrefix returns the highest compaction floor whose
// keyspace overlaps the keys beginning with prefix (every key, for an empty
// prefix).
func (s *Store) CompactedRevisionForPrefix(prefix []byte) int64 {
	return s.floors.Load().forRange(prefix, prefixEnd(prefix))
}

// CompactPrefix compacts the keys beginning with prefix to revision in a batch
// of its own. See CompactPrefixInBatch.
func (s *Store) CompactPrefix(prefix []byte, revision int64) error {
	batch := s.storage.Batch()
	defer func() { _ = batch.Close() }()

	if err := s.validateCompaction(prefix, revision); err != nil {
		return err
	}
	if err := s.compactInto(batch, prefix, revision, true); err != nil {
		return err
	}
	// The floor is published BEFORE the deletions become visible, so a
	// reader that observes a deletion observes the floor that refuses it
	// (refusedAfterRead), as on the apply path.
	s.publishFloor(prefix, revision)
	if err := batch.Commit(); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// CompactPrefixInBatch queues a compaction of the keys beginning with prefix
// into batch, with etcd's semantics: each such key keeps its entry live at
// revision -- the newest at or below it -- so every read at a revision above
// the floor answers as it did before, and loses every entry older than that;
// a kept entry that is a tombstone goes too when the key has a newer entry,
// since it records only that the key did not exist. Those keys' change-log
// entries go with their data entries, and prefix's floor becomes revision.
//
// The apply path uses the batch form for two reasons: the scan reads through
// batch, so it sees the data entries earlier entries in the same apply batch
// wrote; and the deletions land in the caller's batch, so compaction commits
// atomically with the rest of the apply rather than half a step ahead of it.
// The floor is published immediately, matching CompactPrefix: it is in-memory
// state the caller's commit makes durable, and the apply loop treats a failed
// Update as fatal.
//
// The request is validated first, and a refusal changes nothing:
//
//   - revision below 1 is *CompactRevisionInvalidError;
//   - revision above the current revision is *CompactRevisionFutureError;
//   - revision at or below the floor already covering prefix is
//     *RevisionCompactedError, so two compactions racing to one revision can
//     never move a floor backwards.
//
// Every check reads state the log alone determines, so every replica refuses
// the same commands.
//
// keepRecords says whether a kept entry keeps its change record, its own
// metadata (supersededEntryDeleter). It is part of the command, never of the
// binary that applies it: every replica must write the same state.
func (s *Store) CompactPrefixInBatch(batch storage.Batch, prefix []byte, revision int64, keepRecords bool) error {
	if err := s.validateCompaction(prefix, revision); err != nil {
		return err
	}
	if err := s.compactInto(batch, prefix, revision, keepRecords); err != nil {
		return err
	}
	s.publishFloor(prefix, revision)
	return nil
}

// validateCompaction refuses a compaction of prefix to revision that is out
// of range. Every input is the store's in-memory revision and floors, which
// the apply loop advances entry by entry.
func (s *Store) validateCompaction(prefix []byte, revision int64) error {
	return s.validateRevision(revision, s.CompactionFloor(prefix))
}

// validateRevision refuses a compaction to revision that is below 1, above
// the current revision, or at or below floor, the floor already covering the
// keyspace being compacted.
func (s *Store) validateRevision(revision, floor int64) error {
	if revision < 1 {
		return &CompactRevisionInvalidError{Revision: revision}
	}
	if current := s.CurrentRevision(); revision > current {
		return &CompactRevisionFutureError{Requested: revision, Current: current}
	}
	if revision <= floor {
		return &RevisionCompactedError{Requested: revision, Compacted: floor}
	}
	return nil
}

// publishFloor makes revision prefix's floor in the in-memory snapshot.
func (s *Store) publishFloor(prefix []byte, revision int64) {
	s.publishFloors(func(cur *compactionFloors) *compactionFloors { return cur.with(prefix, revision) })
}

// publishFloors replaces the in-memory floor snapshot with next of it.
func (s *Store) publishFloors(next func(*compactionFloors) *compactionFloors) {
	for {
		cur := s.floors.Load()
		if s.floors.CompareAndSwap(cur, next(cur)) {
			return
		}
	}
}

// compactInto queues the compaction deletions and prefix's floor into batch,
// reading the entries to remove through batch as well.
func (s *Store) compactInto(batch storage.Batch, prefix []byte, revision int64, keepRecords bool) error {
	iter := batch.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte{prefixData},
		UpperBound: []byte{prefixData + 1},
	})
	defer func() { _ = iter.Close() }()

	deleter := supersededEntryDeleter(batch, s.CompactionFloor(prefix), revision, keepRecords)
	if err := forEachDataKeyWithPrefix(iter, prefix, deleter); err != nil {
		return err
	}
	if err := batch.Set(CompactionFloorKey(prefix), EncodeRevision(revision)); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// supersededEntryDeleter returns a visitor that, fed each key's data entries
// in storage order (newest first, with their values), applies etcd's
// compaction rule for revision and queues the deletions into batch:
//
//   - an entry above revision is history the floor does not reach: kept;
//   - the first entry at or below revision is the key's state at revision,
//     which every read above the floor and below the key's next write
//     returns: kept -- unless it is a tombstone, which records only an
//     absence: with it gone a read above the floor finds no entry, the same
//     answer, so it goes, as etcd drops it, whether or not the key was
//     written again;
//   - every older entry is superseded at revision: deleted.
//
// The change log of the compacted keys at or below revision goes too: every
// change is recorded as a data entry and a change-log entry at the same (key,
// revision), so each deleted data entry has its change-log entry deleted
// with it. The kept entry's change-log entry holds that entry's own create
// revision, version and lease, which a read above the floor answers it with
// (entryMetaFrom) and which nothing else records: it stays, marked retained
// (changeRetained), so a change scan, which replays changes, skips it. An
// entry kept by an earlier compaction, at or below previous, is already
// marked. Without keepRecords the kept entry's change-log entry is deleted
// too: that is what the commands from before records were retained mean, and
// a replica of an earlier release applies them so. The change log is
// therefore collected in exactly the work the data scan already does, the
// entries under the compacted keyspace, and never by walking the revision
// window, which holds every other database's changes too.
func supersededEntryDeleter(batch storage.Batch, previous, revision int64, keepRecords bool) func(raw, value []byte) error {
	// The key group is the encoded key without its trailing 8-byte
	// complemented revision.
	var (
		group  []byte
		atLive bool // the key's entry live at revision has been visited
	)
	return func(raw, value []byte) error {
		if g := raw[:len(raw)-8]; !bytes.Equal(g, group) {
			group = append(group[:0], g...)
			atLive = false
		}
		_, entryRev, err := DecodeDataKey(raw)
		if err != nil {
			return nil
		}
		if entryRev > revision {
			return nil
		}
		if !atLive {
			atLive = true
			if !isTombstone(value) {
				switch {
				case entryRev <= previous:
					return nil
				case keepRecords:
					return retainChangeRecord(batch, changeLogKey(raw, entryRev))
				default:
					return deleteKey(batch, changeLogKey(raw, entryRev))
				}
			}
		}
		if err := deleteKey(batch, changeLogKey(raw, entryRev)); err != nil {
			return err
		}
		return deleteKey(batch, append([]byte(nil), raw...))
	}
}

// retainChangeRecord marks, in batch, the change-log entry at key as the
// retained metadata of an entry a compaction kept (changeRetained). An
// entry with no change-log entry, which a compaction before records were
// retained left, stays without one.
func retainChangeRecord(batch storage.Batch, key []byte) error {
	val, err := batch.Get(key)
	if err != nil {
		return &CompactionError{Err: err}
	}
	if val == nil {
		return nil
	}
	rec, err := DecodeChangeRecord(val)
	if err != nil {
		return &CompactionError{Err: err}
	}
	if rec.EventType != changePut {
		return nil
	}
	rec.EventType = changeRetained
	if err := batch.Set(key, EncodeChangeRecord(rec)); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// changeLogKey returns the change-log key paired with the data entry raw at
// revision rev.
func changeLogKey(raw []byte, rev int64) []byte {
	key, _ := dataUserKey(raw)
	return EncodeRevIndexKey(rev, key)
}

// deleteKey queues the deletion of key into batch.
func deleteKey(batch storage.Batch, key []byte) error {
	if err := batch.Delete(key); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// isTombstone reports whether an encoded data value is a deletion tombstone.
func isTombstone(value []byte) bool {
	_, tombstone, err := DecodeValue(value)
	return err == nil && tombstone
}

// ---------------------------------------------------------------------------
// Node-keyspace compaction
//
// The node keyspace is every key outside all "<tenant>/<db>/" namespaces
// (tenantid.NamespaceOf): the node's own internal records and the system
// tenant's raw keyspace. Compacting it is a platform act that skips every key
// with a database namespace by construction, so it can never discard any
// tenant's history.
// ---------------------------------------------------------------------------

// NodeCompactionFloor returns the node keyspace's compaction floor.
func (s *Store) NodeCompactionFloor() int64 {
	return s.floors.Load().node
}

// CompactNodeKeyspace compacts the node keyspace to revision in a batch of
// its own. See CompactNodeKeyspaceInBatch.
func (s *Store) CompactNodeKeyspace(revision int64) error {
	batch := s.storage.Batch()
	defer func() { _ = batch.Close() }()

	if err := s.compactNodeInto(batch, revision, true); err != nil {
		return err
	}
	// Published before the deletions are visible, as in CompactPrefix.
	s.publishNodeFloor(revision)
	if err := batch.Commit(); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// CompactNodeKeyspaceInBatch queues a compaction of the node keyspace into
// batch: each key outside all database namespaces is compacted to revision by
// the same rule CompactPrefixInBatch applies -- its entry live at revision is
// kept -- along with those keys' change-log entries; and the node floor
// becomes revision. A key with a database
// namespace is never visited. The revision is validated exactly as
// CompactPrefixInBatch validates it, against the node floor; keepRecords is
// CompactPrefixInBatch's.
func (s *Store) CompactNodeKeyspaceInBatch(batch storage.Batch, revision int64, keepRecords bool) error {
	if err := s.compactNodeInto(batch, revision, keepRecords); err != nil {
		return err
	}
	s.publishNodeFloor(revision)
	return nil
}

// compactNodeInto validates and queues a node-keyspace compaction into batch.
func (s *Store) compactNodeInto(batch storage.Batch, revision int64, keepRecords bool) error {
	if err := s.validateRevision(revision, s.NodeCompactionFloor()); err != nil {
		return err
	}

	iter := batch.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte{prefixData},
		UpperBound: []byte{prefixData + 1},
	})
	defer func() { _ = iter.Close() }()

	deleteSuperseded := supersededEntryDeleter(batch, s.NodeCompactionFloor(), revision, keepRecords)
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		raw := iter.Key()
		userKey, ok := dataUserKey(raw)
		if !ok {
			continue
		}
		if _, namespaced := tenantid.NamespaceOf(userKey); namespaced {
			continue
		}
		if err := deleteSuperseded(raw, iter.Value()); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return &CompactionError{Err: err}
	}
	if err := batch.Set(NodeCompactionFloorKey(), EncodeRevision(revision)); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// publishNodeFloor makes revision the node floor in the in-memory snapshot.
func (s *Store) publishNodeFloor(revision int64) {
	s.publishFloors(func(cur *compactionFloors) *compactionFloors { return cur.withNode(revision) })
}

// ---------------------------------------------------------------------------
// Erasing one key's history
// ---------------------------------------------------------------------------

// EraseKeyHistoryInBatch queues into batch the removal of every data entry of
// key older than revision keep, with those entries' change-log entries, and
// makes keep-1 the key's own floor: a read of key below keep, or a range read,
// watch replay or change scan that covers key and starts below keep, is
// refused with *RevisionCompactedError. No other key is touched, including a
// longer key that begins with key.
//
// Unlike a compaction it keeps no entry live at the floor: it is for a value
// that must not survive, so keep is the key's current entry, which the caller
// wrote into the same batch.
//
// The entries are read through batch, and the floor is published at once, as
// CompactPrefixInBatch does both and for the same reasons. An empty key or a
// key whose current entry is not at keep is refused and nothing is queued.
func (s *Store) EraseKeyHistoryInBatch(batch storage.Batch, key []byte, keep int64) error {
	if len(key) == 0 {
		return &CompactionError{Err: &EncodingError{Reason: "erase key history: empty key"}}
	}
	meta, err := s.getMetadataFrom(batch, key)
	if err != nil {
		return err
	}
	if meta.ModRevision != keep {
		return &CompactionError{Err: &EncodingError{Reason: "erase key history: the kept revision is not the key's current one"}}
	}
	if err := eraseEntriesBelow(batch, key, keep); err != nil {
		return err
	}
	if err := batch.Set(keyFloorKey(key), EncodeRevision(keep-1)); err != nil {
		return &CompactionError{Err: err}
	}
	s.publishFloors(func(cur *compactionFloors) *compactionFloors { return cur.withKey(key, keep-1) })
	return nil
}

// eraseEntriesBelow queues the deletion of key's data entries older than keep
// and of their change-log entries.
func eraseEntriesBelow(batch storage.Batch, key []byte, keep int64) error {
	iter := batch.NewIterator(&storage.IteratorOptions{
		LowerBound: DataKeyPrefix(key),
		UpperBound: DataKeyUpperBound(key),
	})
	defer func() { _ = iter.Close() }()

	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		raw := iter.Key()
		entryKey, rev, err := DecodeDataKey(raw)
		if err != nil {
			return err
		}
		if rev >= keep || !bytes.Equal(entryKey, key) {
			continue
		}
		if err := deleteKey(batch, EncodeRevIndexKey(rev, key)); err != nil {
			return err
		}
		if err := deleteKey(batch, append([]byte(nil), raw...)); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// dataUserKey returns the user key an encoded data key carries, without
// copying it.
func dataUserKey(raw []byte) ([]byte, bool) {
	keyLen, ok := dataKeyLen(raw)
	if !ok || len(raw) != 1+8+keyLen+8 {
		return nil, false
	}
	return raw[9 : 9+keyLen], true
}

// forEachDataKeyWithPrefix calls visit, in storage order, for every encoded
// data key whose user key begins with prefix, with its value. The iterator
// must be bounded to the data namespace.
//
// A data key sorts by user-key LENGTH first ([0x01][keyLen:8][key][rev:8]), so
// the keys under one prefix are one contiguous run per key length, not one
// run overall. This seeks to the prefix within each length present instead of
// walking the namespace, so its cost is one seek per distinct key length plus
// the entries under the prefix -- not every entry of every other database on
// the store.
func forEachDataKeyWithPrefix(iter storage.Iterator, prefix []byte, visit func(raw, value []byte) error) error {
	keyLen := len(prefix)
	for iter.Seek(dataSeekKey(keyLen, prefix)) && iter.Valid() {
		landed, ok := dataKeyLen(iter.Key())
		if !ok || landed < keyLen {
			break
		}
		if landed > keyLen {
			// No key of this length is under prefix; the next length present
			// is where the iterator landed.
			keyLen = landed
			continue
		}
		for ; iter.Valid(); iter.Next() {
			raw := iter.Key()
			if length, ok := dataKeyLen(raw); !ok || length != keyLen || len(raw) != 1+8+keyLen+8 {
				break
			}
			if !bytes.HasPrefix(raw[9:9+keyLen], prefix) {
				// Past the prefix's run for this length.
				break
			}
			if err := visit(raw, iter.Value()); err != nil {
				return err
			}
		}
		keyLen++
	}
	if err := iter.Error(); err != nil {
		return &CompactionError{Err: err}
	}
	return nil
}

// dataSeekKey is the encoded data key a seek for keys of length keyLen at or
// above lower targets: the namespace byte, the length, then lower.
func dataSeekKey(keyLen int, lower []byte) []byte {
	buf := make([]byte, 1+8+len(lower))
	buf[0] = prefixData
	binary.BigEndian.PutUint64(buf[1:9], uint64(keyLen)) //nolint:gosec // G115: keyLen is a non-negative key length
	copy(buf[9:], lower)
	return buf
}

// dataKeyLen returns the user-key length an encoded data key declares.
func dataKeyLen(encoded []byte) (int, bool) {
	if len(encoded) < 17 || encoded[0] != prefixData {
		return 0, false
	}
	return int(binary.BigEndian.Uint64(encoded[1:9])), true //nolint:gosec // G115: bounded by the encoded key's own length
}
