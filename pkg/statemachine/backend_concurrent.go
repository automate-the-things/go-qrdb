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

const kvConcurrentShardCount = 16

// Compile-time interface assertion.
var _ Backend = (*ConcurrentBackend)(nil)

// kvConcurrentShard is a single partition of the in-memory key-value data
// for ConcurrentBackend, protected by its own read-write mutex.
type kvConcurrentShard struct {
	mu   sync.RWMutex
	data map[string][]byte
}

// ConcurrentBackend is a 16-shard in-memory key-value backend. Writes
// lock only the target shard, enabling high concurrency for concurrent
// state machine lookups.
type ConcurrentBackend struct {
	shards [kvConcurrentShardCount]kvConcurrentShard
}

// NewConcurrentBackend creates a new ConcurrentBackend with initialized
// shard maps.
func NewConcurrentBackend() *ConcurrentBackend {
	b := &ConcurrentBackend{}
	for i := range b.shards {
		b.shards[i].data = make(map[string][]byte)
	}
	return b
}

// shardFor returns the shard for the given key using xxhash64 with
// bitmask selection.
func (b *ConcurrentBackend) shardFor(key string) *kvConcurrentShard {
	return &b.shards[b.shardIndex(key)]
}

// shardIndex is the index of the shard key belongs to. shardFor and
// ApplyAtomic both resolve through it, so they cannot disagree about a key.
func (b *ConcurrentBackend) shardIndex(key string) int {
	return int(xxhash.Sum64String(key) & (kvConcurrentShardCount - 1))
}

// Get retrieves the value for the given key from its shard.
func (b *ConcurrentBackend) Get(key []byte) ([]byte, error) {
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

// Put stores a key-value pair in the appropriate shard.
func (b *ConcurrentBackend) Put(key, value []byte) error {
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
func (b *ConcurrentBackend) Delete(key []byte) error {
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
func (b *ConcurrentBackend) List(prefix []byte) ([][]byte, error) {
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
func (b *ConcurrentBackend) Scan(prefix []byte, limit int) (map[string][]byte, error) {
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
func (b *ConcurrentBackend) rlockAll() {
	for i := range b.shards {
		b.shards[i].mu.RLock()
	}
}

// runlockAll releases what rlockAll took.
func (b *ConcurrentBackend) runlockAll() {
	for i := len(b.shards) - 1; i >= 0; i-- {
		b.shards[i].mu.RUnlock()
	}
}

// SaveSnapshot captures a consistent point-in-time deep copy of all
// shards by locking them in order, then serializes to the writer.
func (b *ConcurrentBackend) SaveSnapshot(w io.Writer, stopper <-chan struct{}) error {
	// Lock all shards in order.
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
func (b *ConcurrentBackend) RecoverSnapshot(r io.Reader, stopper <-chan struct{}) error {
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
func (b *ConcurrentBackend) GetHash() (uint64, error) {
	return xxhashRecords(b.Records)
}

// Records visits every key-value pair in ascending key order. Each shard is
// read under its own read lock; a view consistent across shards needs the
// state machine's batch lock held exclusively.
func (b *ConcurrentBackend) Records(fn RecordVisitor) error {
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

// Close clears all shard data.
func (b *ConcurrentBackend) Close() error {
	for i := range b.shards {
		s := &b.shards[i]
		s.mu.Lock()
		s.data = nil
		s.mu.Unlock()
	}
	return nil
}

// PutDurable delegates to Put, and DeleteDurable to Delete, for the same
// reason StandardBackend's do: sharding changes which mutex a key uses, not
// whether the write has landed by the time Put or Delete returns.
func (b *ConcurrentBackend) PutDurable(key, value []byte) error { return b.Put(key, value) }

// DeleteDurable delegates to Delete — see PutDurable.
func (b *ConcurrentBackend) DeleteDurable(key []byte) error { return b.Delete(key) }

// ApplyAtomic holds every touched shard's write lock across the whole set;
// see applyAcrossShards.
func (b *ConcurrentBackend) ApplyAtomic(muts []Mutation) error {
	applyAcrossShards(muts, shardSet{
		indexOf: b.shardIndex,
		lock:    func(i int) *sync.RWMutex { return &b.shards[i].mu },
		data:    func(i int) map[string][]byte { return b.shards[i].data },
	})
	return nil
}
