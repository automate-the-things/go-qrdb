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

// keyspace.go is the SINGLE source of truth for all MVCC on-disk key encoding.
//
// Canonical format:
//
//	DataKey:      [0x01][keyLen:8 BE][key][complement(revision):8 BE]
//	MetaKey:      [0x02][keyLen:8 BE][key]
//	RevisionKey:  [0x03]
//	FloorKey:     [0x04][prefix]          (compaction floor of a keyspace prefix)
//	RevIndexKey:  [0x05][revision:8 BE ASCENDING][key]
//	NodeFloorKey: [0x06]                  (compaction floor of the node keyspace)
//	KeyFloorKey:  [0x07][key]             (compaction floor of one exact key)
//	Metadata:     [createRev:8][modRev:8][version:8][leaseID:8]  (32 bytes fixed)
//	Entry:        [flag:flagLive|flagTombstone][value]
//	ChangeRecord: [eventType:1][createRev:8][version:8][leaseID:8]  (25 bytes fixed)
//
// The complement (math.MaxUint64 - revision) ensures descending revision sort
// in byte order, making the latest revision the first result in a prefix scan.
//
// The RevIndex keyspace is the inverse: revision is encoded ASCENDING (plain BE,
// not complemented) so a forward iteration yields changes in revision order —
// the scan a watch replay performs from a start revision. A single Raft entry
// (transaction) assigns ONE revision to every key it mutates, so the user key is
// appended to disambiguate the multiple changes that share that revision; within
// a revision they sort by key. The user key is recovered as everything after the
// 9-byte [prefix][revision] header, so no length prefix is needed. The change
// record deliberately omits the value: the value (or tombstone) for a change is
// already the data entry at (key, revision), so replay reads it from there rather
// than duplicating it in the index.

package mvcc

import (
	"bytes"
	"encoding/binary"
	"math"
)

// Key prefixes partition the storage keyspace into logical namespaces.
const (
	prefixData     = byte(0x01)
	prefixMeta     = byte(0x02)
	prefixRevision = byte(0x03)
	prefixCompact  = byte(0x04)
	prefixRevIndex = byte(0x05)
	prefixNodeComp = byte(0x06)
	prefixKeyComp  = byte(0x07)
)

// Change event types recorded in the revision index. These mirror the watch
// package's put/delete distinction without importing it (the mvcc layer must
// not depend on watch).
const (
	changePut    = byte(0x00)
	changeDelete = byte(0x01)
	// changeRetained marks the change-log entry of a data entry a compaction
	// kept: the entry's own metadata, which a historical read answers it
	// with, and no change a change scan replays (supersededEntryDeleter).
	changeRetained = byte(0x02)
)

// changeRecordSize is the fixed size of a serialized ChangeRecord in bytes.
// Layout: [eventType:1][createRevision:8][version:8][leaseID:8].
const changeRecordSize = 25

// Entry flags distinguish live values from tombstones in data entries.
const (
	flagLive      = byte(0x00)
	flagTombstone = byte(0x01)
)

// metaSize is the fixed size of serialized MVCC metadata in bytes.
// Layout: [createRevision:8][modRevision:8][version:8][leaseID:8].
const metaSize = 32

// KeyMeta holds per-key MVCC state persisted alongside metadata keys.
type KeyMeta struct {
	CreateRevision int64
	ModRevision    int64
	Version        int64
	LeaseID        int64
}

// ---------------------------------------------------------------------------
// Data key encoding
// ---------------------------------------------------------------------------

// EncodeDataKey creates a versioned data key for storage.
// Format: [0x01][keyLen:8 BE][key][complement(revision):8 BE]
//
// The complement (MaxUint64 - revision) ensures descending revision order
// within a key's entries, so prefix iteration yields the latest first.
func EncodeDataKey(key []byte, revision int64) []byte {
	buf := make([]byte, 1+8+len(key)+8)
	buf[0] = prefixData
	//nolint:gosec // G115: int to uint64 conversion for length encoding - key length is always positive and bounded
	binary.BigEndian.PutUint64(buf[1:9], uint64(len(key)))
	copy(buf[9:9+len(key)], key)
	binary.BigEndian.PutUint64(buf[9+len(key):], complementRevision(revision))
	return buf
}

// DecodeDataKey extracts the user key and revision from an encoded data key.
func DecodeDataKey(encoded []byte) (key []byte, revision int64, err error) {
	if len(encoded) < 17 { // 1 + 8 + 0 + 8 minimum
		return nil, 0, &EncodingError{Reason: "data key too short"}
	}
	if encoded[0] != prefixData {
		return nil, 0, &EncodingError{Reason: "invalid data key prefix"}
	}
	keyLen := binary.BigEndian.Uint64(encoded[1:9])
	//nolint:gosec // G115: uint64 to int conversion - keyLen is bounded by encoded length
	if 1+8+int(keyLen)+8 != len(encoded) {
		return nil, 0, &EncodingError{Reason: "data key length mismatch"}
	}
	key = make([]byte, keyLen)
	copy(key, encoded[9:9+keyLen]) // #nosec G602 -- len(encoded) == 1+8+keyLen+8 is checked above
	complement := binary.BigEndian.Uint64(encoded[9+keyLen:])
	revision = uncomplement(complement)
	return key, revision, nil
}

// DataKeyPrefix returns the prefix for all revisions of a given key.
// Used for prefix-bounded iteration over a key's version history.
func DataKeyPrefix(key []byte) []byte {
	buf := make([]byte, 1+8+len(key))
	buf[0] = prefixData
	//nolint:gosec // G115: int to uint64 conversion for length encoding - key length is always positive and bounded
	binary.BigEndian.PutUint64(buf[1:9], uint64(len(key)))
	copy(buf[9:], key)
	return buf
}

// DataKeyUpperBound returns the exclusive upper bound for iterating
// all revisions of a given key. This is the data key prefix with the
// complement bytes set to 0xFF (representing revision 0, the lowest),
// followed by a sentinel byte to be strictly after any valid entry.
func DataKeyUpperBound(key []byte) []byte {
	prefix := DataKeyPrefix(key)
	upper := make([]byte, len(prefix)+8)
	copy(upper, prefix)
	// All 8 complement bytes set to 0xFF represents revision 0 (the lowest).
	// Any valid entry will sort before this.
	for i := len(prefix); i < len(upper); i++ {
		upper[i] = 0xFF
	}
	// Add one more byte to be strictly after any valid entry.
	return append(upper, 0x00)
}

// ---------------------------------------------------------------------------
// Meta key encoding
// ---------------------------------------------------------------------------

// EncodeMetaKey creates a metadata key for storage.
// Format: [0x02][keyLen:8 BE][key]
//
// The 8-byte length prefix ensures unambiguous decoding while preserving
// correct ordering within the meta keyspace.
func EncodeMetaKey(key []byte) []byte {
	buf := make([]byte, 1+8+len(key))
	buf[0] = prefixMeta
	//nolint:gosec // G115: int to uint64 conversion for length encoding - key length is always positive and bounded
	binary.BigEndian.PutUint64(buf[1:9], uint64(len(key)))
	copy(buf[9:], key)
	return buf
}

// DecodeMetaKey extracts the user key from an encoded metadata key.
func DecodeMetaKey(encoded []byte) ([]byte, error) {
	if len(encoded) < 9 { // 1 prefix + 8 keyLen minimum
		return nil, &EncodingError{Reason: "meta key too short"}
	}
	if encoded[0] != prefixMeta {
		return nil, &EncodingError{Reason: "invalid meta key prefix"}
	}
	keyLen := binary.BigEndian.Uint64(encoded[1:9])
	//nolint:gosec // G115: uint64 to int conversion for validation - keyLen is bounded by encoded length
	if len(encoded) != int(1+8+keyLen) {
		return nil, &EncodingError{Reason: "meta key length mismatch"}
	}
	key := make([]byte, keyLen)
	copy(key, encoded[9:])
	return key, nil
}

// MetaLowerBound returns the lower bound for iterating all meta keys.
func MetaLowerBound() []byte {
	return []byte{prefixMeta}
}

// MetaUpperBound returns the exclusive upper bound for iterating all meta keys.
func MetaUpperBound() []byte {
	return []byte{prefixRevision}
}

// storedUserKey returns the user key a stored record belongs to: the key of
// a data revision, of a meta record or of a revision-index entry. Records
// of no single key (the revision counter, compaction floors) and keys that
// do not decode report false. A user-key prefix has no byte-prefix form in
// this keyspace (the key length precedes the key), so a selection by user
// key prefix decodes each stored key through this.
func storedUserKey(stored []byte) ([]byte, bool) {
	if len(stored) == 0 {
		return nil, false
	}
	var (
		key []byte
		err error
	)
	switch stored[0] {
	case prefixData:
		key, _, err = DecodeDataKey(stored)
	case prefixMeta:
		key, err = DecodeMetaKey(stored)
	case prefixRevIndex:
		_, key, err = DecodeRevIndexKey(stored)
	default:
		return nil, false
	}
	if err != nil {
		return nil, false
	}
	return key, true
}

// StoredSelectionKey returns the key a database selection tests for a record
// of a store beneath the MVCC engine. An MVCC data, meta or revision-index
// record answers its logical key. The engine's own counters (revision,
// compaction floors) belong to no database and answer false, and so does an
// engine record whose key does not decode: no database can be named as its
// owner, so no selection takes it.
// Every other record is written raw beside the engine -- time-series points,
// metric indexes and retention policies, secondary-index entries and the
// index catalog -- and its stored key is its own key, which carries the
// database's namespace. That key is stored itself, not a copy: a caller that
// keeps it past the iterator step it came from clones it.
func StoredSelectionKey(stored []byte) ([]byte, bool) {
	if len(stored) == 0 {
		return nil, false
	}
	switch stored[0] {
	case prefixData, prefixMeta, prefixRevIndex:
		return storedUserKey(stored)
	case prefixRevision, prefixCompact, prefixNodeComp:
		return nil, false
	default:
		return stored, true
	}
}

// ---------------------------------------------------------------------------
// Revision key encoding
// ---------------------------------------------------------------------------

// RevisionKey returns the storage key for the global revision counter.
func RevisionKey() []byte {
	return []byte{prefixRevision}
}

// CompactionFloorKey returns the storage key holding the compaction floor of
// the keys beginning with prefix: [0x04][prefix]. The empty prefix -- every
// key of the store -- is the bare [0x04], which only a store that IS one
// database's keyspace (a raft-isolated database's own shard) ever writes.
func CompactionFloorKey(prefix []byte) []byte {
	buf := make([]byte, 1+len(prefix))
	buf[0] = prefixCompact
	copy(buf[1:], prefix)
	return buf
}

// NodeCompactionFloorKey returns the storage key holding the node keyspace's
// compaction floor: the floor of every key outside all database namespaces.
func NodeCompactionFloorKey() []byte {
	return []byte{prefixNodeComp}
}

// CompactionFloorLowerBound returns the inclusive lower bound for iterating
// every compaction floor key.
func CompactionFloorLowerBound() []byte {
	return []byte{prefixCompact}
}

// CompactionFloorUpperBound returns the exclusive upper bound for iterating
// every compaction floor key.
func CompactionFloorUpperBound() []byte {
	return []byte{prefixRevIndex}
}

// DecodeCompactionFloorKey returns the keyspace prefix a compaction floor key
// names.
func DecodeCompactionFloorKey(encoded []byte) ([]byte, error) {
	if len(encoded) < 1 || encoded[0] != prefixCompact {
		return nil, &EncodingError{Reason: "invalid compaction floor key prefix"}
	}
	prefix := make([]byte, len(encoded)-1)
	copy(prefix, encoded[1:])
	return prefix, nil
}

// keyFloorKey returns the storage key holding the compaction floor of the
// single key key: [0x07][key].
func keyFloorKey(key []byte) []byte {
	buf := make([]byte, 1+len(key))
	buf[0] = prefixKeyComp
	copy(buf[1:], key)
	return buf
}

// EncodeRevision serializes a revision as 8-byte big-endian.
func EncodeRevision(rev int64) []byte {
	buf := make([]byte, 8)
	//nolint:gosec // G115: int64 to uint64 conversion for binary encoding - revisions are always positive
	binary.BigEndian.PutUint64(buf, uint64(rev))
	return buf
}

// DecodeRevision deserializes a revision from 8-byte big-endian.
func DecodeRevision(data []byte) (int64, error) {
	if len(data) != 8 {
		return 0, &EncodingError{Reason: "revision data must be 8 bytes"}
	}
	//nolint:gosec // G115: uint64 to int64 conversion from storage - original value was int64
	return int64(binary.BigEndian.Uint64(data)), nil
}

// ---------------------------------------------------------------------------
// Revision-index key encoding
// ---------------------------------------------------------------------------

// ChangeRecord is the value stored in the revision index for one key change.
// The revision itself is the ModRevision and is encoded in the index key, not
// here; the changed value (or tombstone) is the data entry at (Key, revision),
// not duplicated here.
type ChangeRecord struct {
	Key            []byte
	EventType      byte // changePut, changeDelete or changeRetained
	CreateRevision int64
	Version        int64
	LeaseID        int64
}

// EncodeRevIndexKey creates a revision-index key for a change to key at the
// given revision. Format: [0x05][revision:8 BE ascending][key]. Revision is
// ascending (not complemented) so forward iteration replays in revision order.
func EncodeRevIndexKey(revision int64, key []byte) []byte {
	buf := make([]byte, 1+8+len(key))
	buf[0] = prefixRevIndex
	//nolint:gosec // G115: revisions are always positive
	binary.BigEndian.PutUint64(buf[1:9], uint64(revision))
	copy(buf[9:], key)
	return buf
}

// DecodeRevIndexKey extracts the revision and user key from a revision-index key.
func DecodeRevIndexKey(encoded []byte) (revision int64, key []byte, err error) {
	if len(encoded) < 9 { // 1 prefix + 8 revision minimum
		return 0, nil, &EncodingError{Reason: "rev index key too short"}
	}
	if encoded[0] != prefixRevIndex {
		return 0, nil, &EncodingError{Reason: "invalid rev index key prefix"}
	}
	//nolint:gosec // G115: uint64 to int64 from storage - original value was int64
	revision = int64(binary.BigEndian.Uint64(encoded[1:9]))
	key = make([]byte, len(encoded)-9)
	copy(key, encoded[9:])
	return revision, key, nil
}

// RevIndexLowerBound returns the inclusive lower bound for iterating the
// revision index at or after startRevision.
func RevIndexLowerBound(startRevision int64) []byte {
	buf := make([]byte, 9)
	buf[0] = prefixRevIndex
	//nolint:gosec // G115: revisions are always positive
	binary.BigEndian.PutUint64(buf[1:9], uint64(startRevision))
	return buf
}

// RevIndexUpperBound returns the EXCLUSIVE upper bound for iterating the
// revision index up to and including endRevision. Encoding endRevision+1 as the
// bound makes every change at endRevision (regardless of its trailing key) fall
// below it.
func RevIndexUpperBound(endRevision int64) []byte {
	buf := make([]byte, 9)
	buf[0] = prefixRevIndex
	//nolint:gosec // G115: revisions are always positive
	binary.BigEndian.PutUint64(buf[1:9], uint64(endRevision)+1)
	return buf
}

// EncodeChangeRecord serializes a ChangeRecord's fixed fields (25 bytes). The
// key is carried in the index key, not the record body.
func EncodeChangeRecord(r *ChangeRecord) []byte {
	buf := make([]byte, changeRecordSize)
	buf[0] = r.EventType
	//nolint:gosec // G115: revisions/versions/lease IDs are always positive
	binary.BigEndian.PutUint64(buf[1:9], uint64(r.CreateRevision))
	//nolint:gosec // G115
	binary.BigEndian.PutUint64(buf[9:17], uint64(r.Version))
	//nolint:gosec // G115
	binary.BigEndian.PutUint64(buf[17:25], uint64(r.LeaseID))
	return buf
}

// DecodeChangeRecord deserializes a ChangeRecord body. Key is filled in by the
// caller from the index key.
func DecodeChangeRecord(data []byte) (*ChangeRecord, error) {
	if len(data) != changeRecordSize {
		return nil, &EncodingError{Reason: "change record must be 25 bytes"}
	}
	et := data[0]
	if et != changePut && et != changeDelete && et != changeRetained {
		return nil, &EncodingError{Reason: "unknown change record event type"}
	}
	return &ChangeRecord{
		EventType: et,
		//nolint:gosec // G115: uint64 to int64 from storage - original values were int64
		CreateRevision: int64(binary.BigEndian.Uint64(data[1:9])),
		//nolint:gosec // G115
		Version: int64(binary.BigEndian.Uint64(data[9:17])),
		//nolint:gosec // G115
		LeaseID: int64(binary.BigEndian.Uint64(data[17:25])),
	}, nil
}

// ---------------------------------------------------------------------------
// Metadata encoding
// ---------------------------------------------------------------------------

// EncodeMeta serializes KeyMeta to a fixed 32-byte representation.
func EncodeMeta(m *KeyMeta) []byte {
	buf := make([]byte, metaSize)
	//nolint:gosec // G115: int64 to uint64 conversion for binary encoding - values are always positive revision numbers
	binary.BigEndian.PutUint64(buf[0:8], uint64(m.CreateRevision))
	//nolint:gosec // G115: int64 to uint64 conversion for binary encoding - values are always positive revision numbers
	binary.BigEndian.PutUint64(buf[8:16], uint64(m.ModRevision))
	//nolint:gosec // G115: int64 to uint64 conversion for binary encoding - values are always positive version numbers
	binary.BigEndian.PutUint64(buf[16:24], uint64(m.Version))
	//nolint:gosec // G115: int64 to uint64 conversion for binary encoding - lease IDs are always positive
	binary.BigEndian.PutUint64(buf[24:32], uint64(m.LeaseID))
	return buf
}

// DecodeMeta deserializes KeyMeta from its binary representation.
func DecodeMeta(data []byte) (*KeyMeta, error) {
	if len(data) != metaSize {
		return nil, &EncodingError{Reason: "metadata must be 32 bytes"}
	}
	return &KeyMeta{
		//nolint:gosec // G115: uint64 to int64 conversion from storage - original values were int64
		CreateRevision: int64(binary.BigEndian.Uint64(data[0:8])),
		//nolint:gosec // G115: uint64 to int64 conversion from storage - original values were int64
		ModRevision: int64(binary.BigEndian.Uint64(data[8:16])),
		//nolint:gosec // G115: uint64 to int64 conversion from storage - original values were int64
		Version: int64(binary.BigEndian.Uint64(data[16:24])),
		//nolint:gosec // G115: uint64 to int64 conversion from storage - original values were int64
		LeaseID: int64(binary.BigEndian.Uint64(data[24:32])),
	}, nil
}

// RebindStoredLease returns value, a stored record's value under its stored
// key, with the lease id it carries mapped through rebind: a key's metadata
// and its revision-index change records name the lease the key was written
// under, and a client reads that id back (and revokes it). rebind returns 0
// for a lease that is not carried over, which leaves the record without one.
// Records of every other kind, and records of no lease, are returned
// unchanged.
func RebindStoredLease(stored, value []byte, rebind func(old int64) int64) ([]byte, error) {
	if len(stored) == 0 {
		return value, nil
	}
	switch stored[0] {
	case prefixMeta:
		m, err := DecodeMeta(value)
		if err != nil {
			return nil, &StoreError{Op: "rebind meta lease", Err: err}
		}
		if m.LeaseID == 0 {
			return value, nil
		}
		m.LeaseID = rebind(m.LeaseID)
		return EncodeMeta(m), nil
	case prefixRevIndex:
		r, err := DecodeChangeRecord(value)
		if err != nil {
			return nil, &StoreError{Op: "rebind change record lease", Err: err}
		}
		if r.LeaseID == 0 {
			return value, nil
		}
		r.LeaseID = rebind(r.LeaseID)
		return EncodeChangeRecord(r), nil
	default:
		return value, nil
	}
}

// ---------------------------------------------------------------------------
// Data value encoding
// ---------------------------------------------------------------------------

// EncodeValue prepends a live flag byte to the value.
func EncodeValue(value []byte) []byte {
	buf := make([]byte, 1+len(value))
	buf[0] = flagLive
	copy(buf[1:], value)
	return buf
}

// EncodeTombstone creates a tombstone data value.
func EncodeTombstone() []byte {
	return []byte{flagTombstone}
}

// DecodeValue extracts the flag and value from a data entry.
// Returns isTombstone=true for deletion tombstones.
func DecodeValue(data []byte) (value []byte, isTombstone bool, err error) {
	if len(data) < 1 {
		return nil, false, &EncodingError{Reason: "data value too short"}
	}
	switch data[0] {
	case flagLive:
		return data[1:], false, nil
	case flagTombstone:
		return nil, true, nil
	default:
		return nil, false, &EncodingError{Reason: "unknown data value flag"}
	}
}

// ---------------------------------------------------------------------------
// Key comparison
// ---------------------------------------------------------------------------

// CompareKeys compares two user keys lexicographically.
// Returns:
//
//	-1 if a < b
//	 0 if a == b
//	+1 if a > b
func CompareKeys(a, b []byte) int {
	return bytes.Compare(a, b)
}

// IsInRange checks if key is within [start, end).
// If end is nil, only checks if key >= start.
func IsInRange(key, start, end []byte) bool {
	if CompareKeys(key, start) < 0 {
		return false
	}
	if end != nil && CompareKeys(key, end) >= 0 {
		return false
	}
	return true
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// complementRevision converts a revision to its complement for descending sort.
func complementRevision(rev int64) uint64 {
	return math.MaxUint64 - uint64(rev) //nolint:gosec // G115: int64 to uint64 for complement encoding
}

// uncomplement converts a complement value back to the original revision.
func uncomplement(c uint64) int64 {
	return int64(math.MaxUint64 - c) //nolint:gosec // G115: uint64 to int64 for complement decoding
}
