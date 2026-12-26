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

package statemachine

import (
	"context"
	"encoding/binary"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/cespare/xxhash/v2"
)

const defaultHighPerfShardCount = 256

// Compile-time interface assertion.
var _ Backend = (*HighPerfBackend)(nil)

// HighPerfConfig configures a HighPerfBackend at construction time.
type HighPerfConfig struct {
	// ShardCount is the number of shards. Must be a power of 2.
	// Defaults to 256 when zero or invalid.
	ShardCount int
}

// highPerfShard is a single partition of the in-memory key-value data
// for HighPerfBackend, protected by its own read-write mutex.
type highPerfShard struct {
	mu   sync.RWMutex
	data map[string][]byte
}

// HighPerfBackend is a high-performance in-memory key-value backend with
// configurable shard count. It combines the concurrency model of
// ConcurrentBackend (allowing concurrent reads during writes) with the
// high shard count of FastBackend, but without any disk persistence.
//
// The shard count must be a power of 2 to enable bitmask-based shard
// selection (O(1) with no modulo). This backend is designed for
// data-plane state such as connection tracking and NAT session tables
// where low-latency in-memory access is critical and durability is
// handled by Raft replication.
type HighPerfBackend struct {
	shards    []highPerfShard
	shardMask uint64
}

// NewHighPerfBackend creates a new HighPerfBackend with the given
// configuration. When cfg is nil or ShardCount is not a valid power
// of 2, the default of 256 shards is used.
func NewHighPerfBackend(cfg *HighPerfConfig) *HighPerfBackend {
	shardCount := defaultHighPerfShardCount
	if cfg != nil && cfg.ShardCount > 0 && isPowerOfTwo(cfg.ShardCount) {
		shardCount = cfg.ShardCount
	}

	b := &HighPerfBackend{
		shards:    make([]highPerfShard, shardCount),
		shardMask: uint64(shardCount - 1),
	}
	for i := range b.shards {
		b.shards[i].data = make(map[string][]byte)
	}
	return b
}

// isPowerOfTwo returns true if n is a positive power of 2.
func isPowerOfTwo(n int) bool {
	return n > 0 && (n&(n-1)) == 0
}

// ShardCount returns the number of shards in this backend.
func (b *HighPerfBackend) ShardCount() int {
	return len(b.shards)
}

// shardFor returns the shard for the given key using xxhash64 with
// bitmask selection for O(1) constant-time lookup.
func (b *HighPerfBackend) shardFor(key string) *highPerfShard {
	return &b.shards[b.shardIndex(key)]
}

// shardIndex is the index of the shard key belongs to. shardFor and
// ApplyAtomic both resolve through it, so they cannot disagree about a key.
func (b *HighPerfBackend) shardIndex(key string) int {
	return int(xxhash.Sum64String(key) & b.shardMask)
}

// Get retrieves the value for the given key from its shard. Returns a
// defensive copy to prevent callers from mutating internal state.
func (b *HighPerfBackend) Get(key []byte) ([]byte, error) {
	k := string(key)
	s := b.shardFor(k)

	s.mu.RLock()
	val, found := s.data[k]
	s.mu.RUnlock()

	if !found {
		return nil, nil
	}

	cp := make([]byte, len(val))
	copy(cp, val)
	return cp, nil
}

// Put stores a key-value pair in the appropriate shard. The value is
// defensively copied to prevent external mutation.
func (b *HighPerfBackend) Put(key, value []byte) error {
	k := string(key)
	owned := make([]byte, len(value))
	copy(owned, value)

	s := b.shardFor(k)
	s.mu.Lock()
	s.data[k] = owned
	s.mu.Unlock()
	return nil
}

// Delete removes a key from the appropriate shard.
func (b *HighPerfBackend) Delete(key []byte) error {
	k := string(key)
	s := b.shardFor(k)

	s.mu.Lock()
	delete(s.data, k)
	s.mu.Unlock()
	return nil
}

// List returns all keys matching the given prefix across all shards, sorted.
//
// Every shard's read lock is held for the whole sweep, taken in ascending
// order as SaveSnapshot takes them, so a List never sees part of a set
// ApplyAtomic is committing across shards.
func (b *HighPerfBackend) List(prefix []byte) ([][]byte, error) {
	p := string(prefix)

	b.rlockAll()
	var keys [][]byte
	for i := range b.shards {
		for k := range b.shards[i].data {
			if len(prefix) == 0 || strings.HasPrefix(k, p) {
				keys = append(keys, []byte(k))
			}
		}
	}
	b.runlockAll()

	sort.Slice(keys, func(i, j int) bool {
		return string(keys[i]) < string(keys[j])
	})
	return keys, nil
}

// Scan returns all key-value pairs matching the given prefix across all
// shards. When limit > 0, the scan stops after collecting that many entries.
//
// Every shard's read lock is held for the whole sweep, as List holds them, so
// a Scan never sees part of a set ApplyAtomic is committing across shards.
func (b *HighPerfBackend) Scan(prefix []byte, limit int) (map[string][]byte, error) {
	p := string(prefix)
	if limit <= 0 {
		limit = 10000
	}

	result := make(map[string][]byte)
	b.rlockAll()
	defer b.runlockAll()
	for i := range b.shards {
		for k, v := range b.shards[i].data {
			if !strings.HasPrefix(k, p) {
				continue
			}
			cp := make([]byte, len(v))
			copy(cp, v)
			result[k] = cp
			if len(result) >= limit {
				return result, nil
			}
		}
	}
	return result, nil
}

// rlockAll read-locks every shard in ascending order — the order
// SaveSnapshot and ApplyAtomic take them in, so no two lockers wait on each
// other.
func (b *HighPerfBackend) rlockAll() {
	for i := range b.shards {
		b.shards[i].mu.RLock()
	}
}

// runlockAll releases what rlockAll took.
func (b *HighPerfBackend) runlockAll() {
	for i := len(b.shards) - 1; i >= 0; i-- {
		b.shards[i].mu.RUnlock()
	}
}

// SaveSnapshot captures a consistent point-in-time deep copy of all
// shards by locking them in order, then serializes to the writer.
//
// Format: [entryCount:4 LE][entries...]
// Each entry: [keyLen:4 LE][key][valueLen:4 LE][value].
func (b *HighPerfBackend) SaveSnapshot(w io.Writer, stopper <-chan struct{}) error {
	// Lock all shards in order for a consistent snapshot.
	for i := range b.shards {
		b.shards[i].mu.RLock()
	}

	clone := make(map[string][]byte)
	for i := range b.shards {
		for k, v := range b.shards[i].data {
			cp := make([]byte, len(v))
			copy(cp, v)
			clone[k] = cp
		}
	}

	for i := range b.shards {
		b.shards[i].mu.RUnlock()
	}

	// Write entry count.
	countBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(countBuf, uint32(len(clone)))
	if _, err := w.Write(countBuf); err != nil {
		return &SnapshotError{Op: "save", Inner: err}
	}

	buf := make([]byte, 4)
	for k, v := range clone {
		select {
		case <-stopper:
			return &SnapshotError{Op: "save", Inner: context.Canceled}
		default:
		}

		keyBytes := []byte(k)
		binary.LittleEndian.PutUint32(buf, uint32(len(keyBytes)))
		if _, err := w.Write(buf); err != nil {
			return &SnapshotError{Op: "save", Inner: err}
		}
		if _, err := w.Write(keyBytes); err != nil {
			return &SnapshotError{Op: "save", Inner: err}
		}

		binary.LittleEndian.PutUint32(buf, uint32(len(v)))
		if _, err := w.Write(buf); err != nil {
			return &SnapshotError{Op: "save", Inner: err}
		}
		if _, err := w.Write(v); err != nil {
			return &SnapshotError{Op: "save", Inner: err}
		}
	}

	return nil
}

// RecoverSnapshot clears all shards and rebuilds from the reader.
func (b *HighPerfBackend) RecoverSnapshot(r io.Reader, stopper <-chan struct{}) error {
	// Clear all shards.
	for i := range b.shards {
		s := &b.shards[i]
		s.mu.Lock()
		s.data = make(map[string][]byte)
		s.mu.Unlock()
	}

	countBuf := make([]byte, 4)
	if _, err := io.ReadFull(r, countBuf); err != nil {
		return &SnapshotError{Op: "recover", Inner: err}
	}
	entryCount := binary.LittleEndian.Uint32(countBuf)

	lenBuf := make([]byte, 4)
	for i := uint32(0); i < entryCount; i++ {
		select {
		case <-stopper:
			return &SnapshotError{Op: "recover", Inner: context.Canceled}
		default:
		}

		if _, err := io.ReadFull(r, lenBuf); err != nil {
			return &SnapshotError{Op: "recover", Inner: err}
		}
		keyLen := binary.LittleEndian.Uint32(lenBuf)
		keyBuf := make([]byte, keyLen)
		if _, err := io.ReadFull(r, keyBuf); err != nil {
			return &SnapshotError{Op: "recover", Inner: err}
		}

		if _, err := io.ReadFull(r, lenBuf); err != nil {
			return &SnapshotError{Op: "recover", Inner: err}
		}
		valLen := binary.LittleEndian.Uint32(lenBuf)
		valBuf := make([]byte, valLen)
		if _, err := io.ReadFull(r, valBuf); err != nil {
			return &SnapshotError{Op: "recover", Inner: err}
		}

		key := string(keyBuf)
		s := b.shardFor(key)
		s.mu.Lock()
		s.data[key] = valBuf
		s.mu.Unlock()
	}

	return nil
}

// GetHash computes a deterministic xxhash64 hash over all key-value
// pairs, visited in ascending key order.
func (b *HighPerfBackend) GetHash() (uint64, error) {
	return xxhashRecords(b.Records)
}

// Records visits every key-value pair in ascending key order. Each shard is
// read under its own read lock; a view consistent across shards needs the
// state machine's batch lock held exclusively.
func (b *HighPerfBackend) Records(fn RecordVisitor) error {
	var recs []kvRecord
	for i := range b.shards {
		s := &b.shards[i]
		s.mu.RLock()
		for k, v := range s.data {
			recs = append(recs, kvRecord{key: k, value: v})
		}
		s.mu.RUnlock()
	}
	return visitSorted(recs, fn)
}

// Close clears all shard data and releases resources.
func (b *HighPerfBackend) Close() error {
	for i := range b.shards {
		s := &b.shards[i]
		s.mu.Lock()
		s.data = nil
		s.mu.Unlock()
	}
	return nil
}

// BytesLookup implements sm.NALookup for zero-allocation point lookups.
// It returns the raw value bytes without interface{} boxing.
func (b *HighPerfBackend) BytesLookup(key []byte) ([]byte, error) {
	return b.Get(key)
}

// BytesLookupInto implements sm.NALookupInto for zero-allocation point
// lookups with caller-provided destination buffer.
func (b *HighPerfBackend) BytesLookupInto(key, dst []byte) ([]byte, error) {
	k := string(key)
	s := b.shardFor(k)

	s.mu.RLock()
	val, found := s.data[k]
	s.mu.RUnlock()

	if !found {
		return nil, nil
	}

	if cap(dst) >= len(val) {
		dst = dst[:len(val)]
	} else {
		dst = make([]byte, len(val))
	}
	copy(dst, val)
	return dst, nil
}

// PutDurable delegates to Put, and DeleteDurable to Delete, for the same
// reason StandardBackend's do: this backend is in-memory only, so a write has
// landed by the time Put or Delete returns and nothing arrives later to
// overwrite it.
func (b *HighPerfBackend) PutDurable(key, value []byte) error { return b.Put(key, value) }

// DeleteDurable delegates to Delete — see PutDurable.
func (b *HighPerfBackend) DeleteDurable(key []byte) error { return b.Delete(key) }

// ApplyAtomic holds every touched shard's write lock across the whole set;
// see applyAcrossShards.
func (b *HighPerfBackend) ApplyAtomic(muts []Mutation) error {
	applyAcrossShards(muts, shardSet{
		indexOf: b.shardIndex,
		lock:    func(i int) *sync.RWMutex { return &b.shards[i].mu },
		data:    func(i int) map[string][]byte { return b.shards[i].data },
	})
	return nil
}
