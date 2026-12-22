// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package statemachine

import (
	"bytes"
	"sort"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	memstore "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// SnapshotPairsQuery asks a KV state machine for every client key under
// Prefix, with its value and the lease it is bound to, all read from one
// point-in-time view of its backend: a multi-key write is wholly in the
// answer or wholly out of it, and each key's lease binding is the one the
// same view records. Unlike PrefixQuery the answer is never cut at a key
// count: it is every matching key, or an error.
//
// MaxBytes bounds the keys and values read (0 = unbounded): the read stops
// with *SnapshotPairsTooLargeError at the first pair that crosses it, so the
// state machine never collects more than the caller can use. Uncharged is
// the number of leading bytes of every key the caller does not count (a
// namespace prefix its view strips).
//
// A backend that cannot read one point-in-time view refuses the query with
// *SnapshotPairsUnsupportedError. The answer is []SnapshotPair in key order.
type SnapshotPairsQuery struct {
	Prefix    []byte
	MaxBytes  int64
	Uncharged int
}

// SnapshotPair is one key of a SnapshotPairsQuery answer. Lease is the
// lease the key is bound to, or lease.NoLease.
type SnapshotPair struct {
	Key   []byte
	Value []byte
	Lease int64
}

// SnapshotPairsTooLargeError refuses a SnapshotPairsQuery whose keys and
// values pass its MaxBytes; Read is what had been charged when it stopped.
type SnapshotPairsTooLargeError struct {
	Limit int64
	Read  int64
}

// Error implements error.
func (e *SnapshotPairsTooLargeError) Error() string {
	return "statemachine: snapshot read " + strconv.FormatInt(e.Read, 10) + " bytes, past its limit of " + strconv.FormatInt(e.Limit, 10)
}

// SnapshotPairsUnsupportedError refuses a SnapshotPairsQuery on a state
// machine or backend that cannot read one point-in-time view of its
// keyspace.
type SnapshotPairsUnsupportedError struct{}

// Error implements error.
func (e *SnapshotPairsUnsupportedError) Error() string {
	return "statemachine: this state machine cannot read a point-in-time snapshot of its keys"
}

// pointInTimeScanner is a backend that can visit every key under a prefix,
// in key order, from one point-in-time view, handing each key's lease
// binding record (lease.BindingRecordKey) from the same view, nil when the
// key is bound to none. The slices are valid only during the visit; a visit
// error stops the scan and is returned.
type pointInTimeScanner interface {
	scanPointInTime(prefix []byte, visit func(key, value, binding []byte) error) error
}

// lookupSnapshotPairs answers a SnapshotPairsQuery (see its contract).
func (k *KVStateMachine) lookupSnapshotPairs(q *SnapshotPairsQuery) (interface{}, error) {
	scanner, ok := k.backend.(pointInTimeScanner)
	if !ok {
		return nil, &SnapshotPairsUnsupportedError{}
	}
	return collectSnapshotPairs(q, scanner.scanPointInTime, isStateMachineKey)
}

// SnapshotPairsOfStorage answers a SnapshotPairsQuery (see its contract)
// from one snapshot of store, for an engine that holds its keyspace in a
// storage.Storage directly. Keys in the reserved namespace (IsReservedKey)
// are not the database's data and are skipped.
func SnapshotPairsOfStorage(store storage.Storage, q *SnapshotPairsQuery) ([]SnapshotPair, error) {
	scan := func(prefix []byte, visit func(key, value, binding []byte) error) error {
		return scanStorageSnapshot(store, prefix, visit)
	}
	return collectSnapshotPairs(q, scan, IsReservedKey)
}

// collectSnapshotPairs reads the pairs scan visits under q's prefix,
// skipping the keys skip names, charging each against q's byte bound and
// decoding its lease binding.
func collectSnapshotPairs(q *SnapshotPairsQuery, scan func(prefix []byte, visit func(key, value, binding []byte) error) error, skip func([]byte) bool) ([]SnapshotPair, error) {
	var out []SnapshotPair
	var read int64
	err := scan(q.Prefix, func(key, value, binding []byte) error {
		if skip(key) {
			return nil
		}
		read += int64(max(len(key)-q.Uncharged, 0) + len(value))
		if q.MaxBytes > 0 && read > q.MaxBytes {
			return &SnapshotPairsTooLargeError{Limit: q.MaxBytes, Read: read}
		}
		id := lease.NoLease
		if binding != nil {
			v, ok := lease.DecodeBindingRecord(binding)
			if !ok {
				return &StorageError{Op: "lease_binding_read", Inner: &IncompleteDataError{Reason: "malformed lease binding of " + strconv.Quote(string(key))}}
			}
			id = v
		}
		out = append(out, SnapshotPair{Key: bytes.Clone(key), Value: bytes.Clone(value), Lease: id})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// scanPointInTime visits the keys under prefix from one storage snapshot,
// reading each key's binding record from the same snapshot.
func (b *DiskBackend) scanPointInTime(prefix []byte, visit func(key, value, binding []byte) error) error {
	return scanStorageSnapshot(b.store, prefix, visit)
}

// scanStorageSnapshot visits the keys of store under prefix from one
// snapshot, reading each key's binding record from the same snapshot.
//
// A store whose snapshot is not one lazily read atomic view
// (lazySnapshotStore) is refused before any snapshot is opened: the
// file and object-store engines load every entry of the store to open one,
// past any byte bound, and walk files a concurrent write can change.
func scanStorageSnapshot(store storage.Storage, prefix []byte, visit func(key, value, binding []byte) error) (err error) {
	if !lazySnapshotStore(store) {
		return &SnapshotPairsUnsupportedError{}
	}
	snap, err := store.Snapshot()
	if err != nil {
		return &StorageError{Op: "snapshot", Inner: err}
	}
	defer func() {
		if cerr := snap.Close(); cerr != nil && err == nil {
			err = &StorageError{Op: "snapshot-close", Inner: cerr}
		}
	}()
	return scanSnapshot(snap, prefix, visit)
}

// lazySnapshotStore reports whether store's Snapshot is one atomic
// point-in-time view that reads lazily: opening it neither copies nor loads
// the stored values, so a bounded read through it costs only what it
// visits, and no write lands partly inside it. The memory engine's snapshot
// shares its copy-on-write tree and a Pebble snapshot pins a sequence
// number; the file and object-store engines walk or load their keyspace to
// open one, and any other store is refused too.
func lazySnapshotStore(store storage.Storage) bool {
	switch store.(type) {
	case *memstore.MemoryStorage, *pebblestore.PebbleStorage:
		return true
	default:
		return false
	}
}

// SnapshotPairsOfSnapshot answers a SnapshotPairsQuery (see its contract)
// from snap, one point-in-time view the caller opened and closes, for a
// state machine that holds its keyspace and its lease bindings
// (lease.BindingRecordKey) in one store. skip names the keys that are not
// the database's data.
func SnapshotPairsOfSnapshot(snap storage.Reader, q *SnapshotPairsQuery, skip func(key []byte) bool) ([]SnapshotPair, error) {
	scan := func(prefix []byte, visit func(key, value, binding []byte) error) error {
		return scanSnapshot(snap, prefix, visit)
	}
	return collectSnapshotPairs(q, scan, skip)
}

// scanSnapshot visits the keys of snap under prefix, reading each key's
// binding record from snap.
func scanSnapshot(snap storage.Reader, prefix []byte, visit func(key, value, binding []byte) error) error {
	opts := &storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpperBound(prefix)}
	iter := snap.NewIterator(opts)
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		key := iter.Key()
		if !bytes.HasPrefix(key, prefix) {
			break
		}
		binding, gerr := snap.Get(lease.BindingRecordKey(key))
		if gerr != nil {
			_ = iter.Close()
			return &StorageError{Op: "snapshot-get", Inner: gerr}
		}
		if verr := visit(key, iter.Value(), binding); verr != nil {
			_ = iter.Close()
			return verr
		}
	}
	if ierr := iter.Error(); ierr != nil {
		_ = iter.Close()
		return &StorageError{Op: "snapshot-scan", Inner: ierr}
	}
	if cerr := iter.Close(); cerr != nil {
		return &StorageError{Op: "snapshot-scan-close", Inner: cerr}
	}
	return nil
}

// scanPointInTime visits the keys under prefix under the read lock, which
// every write, ApplyAtomic's included, excludes.
func (b *StandardBackend) scanPointInTime(prefix []byte, visit func(key, value, binding []byte) error) error {
	p := string(prefix)
	b.mu.RLock()
	defer b.mu.RUnlock()
	keys := make([]string, 0)
	for k := range b.data {
		if strings.HasPrefix(k, p) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		binding, bound := b.data[string(lease.BindingRecordKey([]byte(k)))]
		if !bound {
			binding = nil
		}
		if err := visit([]byte(k), b.data[k], binding); err != nil {
			return err
		}
	}
	return nil
}

var (
	_ pointInTimeScanner = (*DiskBackend)(nil)
	_ pointInTimeScanner = (*StandardBackend)(nil)
)
