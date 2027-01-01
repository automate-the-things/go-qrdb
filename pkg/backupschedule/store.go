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

package backupschedule

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
)

// KV is what the store needs of the replicated system keyspace; the MVCC KV
// service the lock service is built on satisfies it. It has no plain write:
// the store decides every write inside its state machine, never by a read
// followed by a write.
type KV interface {
	// PutIfAbsent stores value under key only when the key is absent, and
	// reports whether it did.
	PutIfAbsent(ctx context.Context, key string, value []byte) (stored bool, err error)

	// CompareAndSwap replaces key's value with next only while it equals
	// expected, and reports whether it did.
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (swapped bool, err error)

	// Range returns the key-values in [start, end), or the one at start when
	// end is nil, with a linearizable read.
	Range(ctx context.Context, start, end []byte, opts ...lock.RangeOption) ([]*kv.KeyValue, int64, int64, error)
}

// Store keeps the run records of every schedule. It holds no state beyond its
// KV and is safe for concurrent use.
//
// A KV that cannot write conditionally is refused: the error of NewStore,
// Create or Update then matches kvstore.ErrAtomicWriteUnsupported and nothing
// was written.
type Store struct {
	kv KV
}

// NewStore returns the store of run records over kvs.
func NewStore(kvs KV) (*Store, error) {
	if kvs == nil {
		return nil, &storeError{op: "open the run records", err: kvstore.ErrAtomicWriteUnsupported}
	}
	return &Store{kv: kvs}, nil
}

// Create writes the record of a slot's run if the slot has none, and reports
// whether this call wrote it. On false the stored record is unchanged: the
// slot belongs to whoever created it. On an error the outcome is unknown
// unless it matches kvstore.ErrNotApplied; Get tells.
func (s *Store) Create(ctx context.Context, run Run) (bool, error) {
	const op = "create a run record"
	key, value, err := encodeRun(run)
	if err != nil {
		return false, &storeError{op: op, err: err}
	}
	created, err := s.kv.PutIfAbsent(ctx, key, value)
	if err != nil {
		return false, &storeError{op: op, err: err}
	}
	return created, nil
}

// Update replaces prev, the record as the caller last read or wrote it, with
// next, and reports whether it did. On false the stored record is no longer
// prev, so another member has written it since, and it is unchanged. Both must
// be of one slot. An error is as Create's.
func (s *Store) Update(ctx context.Context, prev, next Run) (bool, error) {
	const op = "update a run record"
	key, expected, err := encodeRun(prev)
	if err != nil {
		return false, &storeError{op: op, err: err}
	}
	nextKey, value, err := encodeRun(next)
	if err != nil {
		return false, &storeError{op: op, err: err}
	}
	if nextKey != key {
		return false, &storeError{op: op, err: &runError{field: "key", value: nextKey}}
	}
	updated, err := s.kv.CompareAndSwap(ctx, key, expected, value)
	if err != nil {
		return false, &storeError{op: op, err: err}
	}
	return updated, nil
}

// Get returns the record of a schedule's slot, and false when it has none.
func (s *Store) Get(ctx context.Context, schedule string, due time.Time) (Run, bool, error) {
	const op = "read a run record"
	key, err := runKey(schedule, due)
	if err != nil {
		return Run{}, false, &storeError{op: op, err: err}
	}
	runs, err := s.read(ctx, op, key, nil)
	if err != nil || len(runs) == 0 {
		return Run{}, false, err
	}
	return runs[0], true, nil
}

// List returns a schedule's records, newest slot first: the limit newest, or
// all of them when limit is not positive. A record that cannot be read fails
// the whole call, so no caller acts on a list with a gap in it.
func (s *Store) List(ctx context.Context, schedule string, limit int) ([]Run, error) {
	const op = "list the run records"
	prefix, err := schedulePrefix(schedule)
	if err != nil {
		return nil, &storeError{op: op, err: err}
	}
	// The prefix ends in the separator, so the next byte value ends its range.
	end := []byte(prefix)
	end[len(end)-1]++
	return s.read(ctx, op, prefix, end,
		lock.WithSort(lock.SortDescend, lock.SortByKey), lock.WithLimit(int64(max(limit, 0))))
}

// read returns the records in a key range, in the order the KV returns them.
func (s *Store) read(ctx context.Context, op, start string, end []byte, opts ...lock.RangeOption) ([]Run, error) {
	kvs, _, _, err := s.kv.Range(ctx, []byte(start), end, opts...)
	if err != nil {
		return nil, &storeError{op: op, err: err}
	}
	runs := make([]Run, 0, len(kvs))
	for _, stored := range kvs {
		run, err := decodeRun(string(stored.Key), stored.Value)
		if err != nil {
			return nil, &storeError{op: op, err: err}
		}
		runs = append(runs, run)
	}
	return runs, nil
}
