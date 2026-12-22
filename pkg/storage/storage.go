// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage

import (
	"bytes"
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/internal/boundediter"
)

// Reader is the read half of a key-value view: point lookups and ordered
// range scans. Storage, Snapshot, and Batch all provide it, so code that only
// reads can be written once and pointed at committed storage, at a
// point-in-time snapshot, or at an uncommitted batch.
//
// Accepting a Reader is what lets a Raft apply loop stay deterministic. An
// apply loop packs a variable number of committed entries into one storage
// batch, and the packing is decided by local timing, so it differs between
// replicas. If entry N+1 read committed storage it would not see entry N's
// writes when they landed in the same batch, and the two replicas would reach
// different states from the same log. Reading through the batch removes the
// dependence on the packing entirely.
type Reader interface {
	// Get retrieves a value by key. Returns nil, nil when key does not exist.
	Get(key []byte) ([]byte, error)

	// NewIterator creates an iterator for scanning key ranges.
	NewIterator(opts *IteratorOptions) Iterator
}

// Storage is the unified key-value storage interface used by all backends.
// Implementations include PebbleDB, in-memory, file-backed, and encrypted
// wrappers. The interface is compatible with go-quicraft's seal.StorageBackend
// via Go duck typing.
type Storage interface {
	Reader

	// Set stores a key-value pair.
	Set(key, value []byte) error

	// Delete removes a key.
	Delete(key []byte) error

	// DeleteRange removes keys in [start, end). A nil end removes keys from
	// start through the end of the keyspace.
	DeleteRange(start, end []byte) error

	// List returns all keys matching the given prefix.
	// An empty prefix returns all keys.
	List(prefix []byte) ([][]byte, error)

	// Exists reports whether the key exists in storage.
	Exists(key []byte) (bool, error)

	// Batch creates a new write batch for atomic multi-key operations.
	Batch() Batch

	// Snapshot creates a point-in-time snapshot for consistent reads.
	Snapshot() (Snapshot, error)

	// Close releases all resources held by the storage.
	Close() error
}

// Syncer is optionally implemented by backends that can flush pending
// writes to stable storage on demand. Callers that checkpoint explicitly
// (e.g. raft state-machine adapters before reporting an applied index)
// type-assert for it:
//
//	if s, ok := stg.(storage.Syncer); ok { err = s.Sync() }
//
// It is deliberately not part of Storage: backends whose every write is
// already durable (or that have no durability at all, like memory) have
// nothing meaningful to add, and widening the core interface would break
// every existing implementation for a capability only some possess.
type Syncer interface {
	// Sync flushes pending writes to stable storage.
	Sync() error
}

// GuardedStorage is an optional interface a Storage backend implements to offer
// an atomic compare-and-swap on raw bytes. It sits beside Storage rather than
// inside it, so existing Storage implementations are unaffected; assert for it
// the same way as for Syncer.
type GuardedStorage interface {
	// CompareAndSwap atomically replaces key's value with next only when its
	// stored value still equals expected. It reports swapped=true when this
	// call replaced the value, and swapped=false with a nil error when the key
	// was absent or held a different value, in which case storage is
	// unchanged. An absent key is never created. A non-nil error means the
	// outcome is unknown.
	CompareAndSwap(ctx context.Context, key, expected, next []byte) (swapped bool, err error)
}

// PendingSettler is optionally implemented by a Storage whose failed batch
// commit can leave a durable commit pending (the object-store and file
// engines' journals). It settles that commit on demand, so a caller that reads before
// it writes (a guard check) decides against the state its own commit will
// land on, not against the state before the pending commit. A nil error means
// nothing is pending afterwards; an error means the commit is still pending,
// and the caller must refuse its write. Assert for it the same way as for
// Syncer.
type PendingSettler interface {
	// SettlePending applies any durable commit a failed batch left pending.
	SettlePending() error
}

// Batch groups multiple writes into an atomic operation.
//
// A Batch is also a Reader, and it reads its own writes: Get and NewIterator
// observe the batch's pending, uncommitted operations layered over the
// committed base, with a pending Delete hiding the committed value. The read
// capability is part of the interface rather than an optional add-on because a
// batch that silently served stale reads would let a Raft apply loop produce
// different state from the same log depending on how it grouped entries — the
// exact defect this contract exists to prevent. Requiring it here turns a
// backend that cannot provide it into a compile error instead of a divergence.
type Batch interface {
	Reader

	// Set stores a key-value pair in the batch.
	Set(key, value []byte) error

	// Delete removes a key in the batch.
	Delete(key []byte) error

	// DeleteRange removes keys in [start, end) in the batch. A nil end removes
	// keys from start through the end of the keyspace.
	DeleteRange(start, end []byte) error

	// Commit applies all batched operations atomically.
	Commit() error

	// Rollback discards all batched operations without applying them.
	Rollback() error

	// Close releases resources held by the batch.
	Close() error
}

// BoundedReader is implemented by a Reader whose iterators read lazily:
// opening an iterator and stepping it n times reads O(n) entries of the
// range, never the whole range up front. A reader that loads or enumerates
// its range before the first step does not implement it, or reports false.
// Callers that promise a bounded read (SPEC row index-paging) refuse a reader
// without it rather than iterate it.
type BoundedReader interface {
	// IteratesBounded reports whether this reader's iterators read lazily.
	IteratesBounded() bool
}

// IteratesBounded reports whether r's iterators read lazily (see
// BoundedReader): r implements BoundedReader and reports true, or r is a
// backend's store marked lazy without a public method (boundediter.Marker).
// Any other reader does not.
func IteratesBounded(r Reader) bool {
	if b, ok := r.(BoundedReader); ok {
		return b.IteratesBounded()
	}
	return boundediter.Marked(r)
}

// Iterator scans key-value pairs within a range.
type Iterator interface {
	// SeekToFirst positions the iterator at the first key.
	SeekToFirst() bool

	// SeekToLast positions the iterator at the last key.
	SeekToLast() bool

	// Seek positions the iterator at the first key >= target.
	Seek(target []byte) bool

	// Next advances the iterator to the next key.
	Next() bool

	// Prev moves the iterator to the previous key.
	Prev() bool

	// Valid reports whether the iterator is positioned at a valid entry.
	Valid() bool

	// Key returns the current key. The returned slice is only valid
	// until the next iterator operation.
	Key() []byte

	// Value returns the current value. The returned slice is only valid
	// until the next iterator operation.
	Value() []byte

	// Error returns any accumulated error encountered during iteration.
	Error() error

	// Close releases resources held by the iterator.
	Close() error
}

// Snapshot provides a consistent point-in-time view of the storage.
type Snapshot interface {
	Reader

	// Close releases resources held by the snapshot.
	Close() error
}

// LazySnapshotter is a Storage whose Snapshot is one atomic point-in-time
// view that reads lazily: opening it neither copies nor loads the stored
// values, so a bounded read through it costs only what it visits, and no
// write lands partly inside it. A Storage whose Snapshot walks or loads its
// keyspace to open (the file and object-store engines) does not implement
// it, and a reader that must bound its memory or read one atomic view
// refuses such a store.
type LazySnapshotter interface {
	// LazySnapshot marks the implementation; it does nothing.
	LazySnapshot()
}

// ValidateRange reports whether [start, end) is a range DeleteRange accepts:
// start must be non-empty, and a non-empty end must sort after it. A nil or
// empty end is unbounded.
func ValidateRange(start, end []byte) error {
	if len(start) == 0 {
		return ErrEmptyKey
	}
	if len(end) > 0 && bytes.Compare(start, end) >= 0 {
		return ErrInvalidRange
	}
	return nil
}

// PrefixEnd returns the smallest key that sorts after every key carrying
// prefix, for use as the exclusive end of a range over that prefix. It returns
// nil, an unbounded end, when no such key exists because the prefix is empty
// or every byte of it is 0xff. The input is never modified.
func PrefixEnd(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// IteratorOptions configures iterator behavior.
type IteratorOptions struct {
	// LowerBound sets the inclusive lower bound of the key range.
	LowerBound []byte

	// UpperBound sets the exclusive upper bound of the key range.
	UpperBound []byte

	// Reverse iterates in descending key order when true.
	Reverse bool

	// OnlyKeys skips reading values when true, improving scan performance
	// when only keys are needed.
	OnlyKeys bool
}
