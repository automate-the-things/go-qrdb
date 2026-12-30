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

// Package backupschedule keeps the claims and the run records of scheduled
// backups in the system store.
//
// One member of a deployment at a time holds the claim to act on the
// schedules. A record of a run is written only together with a check, in one
// atomic step, that the writer still holds that claim, so a member that lost
// it changes no record whenever its write arrives. Every check compares stored
// values, never revisions or two members' clocks, so it is the same on every
// state machine and on a standalone node.
package backupschedule

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

const (
	// maxFinishedRuns is how many records of one schedule and kind are kept
	// that hold no capture at the destination.
	maxFinishedRuns = 1000

	// removeBatch is how many old records one guarded batch removes.
	removeBatch = 100
)

// guardedStore is what the claims and the records need of the system store.
type guardedStore interface {
	kvstore.MultiGuardedBatchKVStore
	kvstore.AtomicKVStore
}

// runStore keeps the claims and the run records.
type runStore struct {
	kv guardedStore
}

// newRunStore returns a store over kv. A kv that cannot apply a guarded batch
// atomically is refused with a *kvstore.GuardedBatchUnsupportedError: without
// it, nothing would keep a member that lost its claim from writing a record.
func newRunStore(kv kvstore.KVStore) (*runStore, error) {
	guarded, ok := kv.(guardedStore)
	if !ok || !kvstore.HasGuardedBatch(kv) {
		return nil, &kvstore.GuardedBatchUnsupportedError{}
	}
	return &runStore{kv: guarded}, nil
}

// claimer returns the one that takes the claim name for member. clk is the
// member's own clock.
func (s *runStore) claimer(name claimName, member string, clk clock.Clock) *claimer {
	return &claimer{kv: s.kv, clk: clk, name: name, member: member}
}

// put writes r under c, which must be the claim for r's kind.
func (s *runStore) put(ctx context.Context, c *claim, r *run) error {
	key, err := runKey(r.Schedule, r.Kind, r.Due)
	if err != nil {
		return err
	}
	if err := checkClaim(c, r.Kind); err != nil {
		return err
	}
	value, err := encodeRun(r)
	if err != nil {
		return err
	}
	return c.write(ctx, []kvstore.KV{{Key: key, Value: value}})
}

// get returns the record of one slot, and false when there is none.
func (s *runStore) get(ctx context.Context, schedule string, kind runKind, due time.Time) (run, bool, error) {
	key, err := runKey(schedule, kind, due)
	if err != nil {
		return run{}, false, err
	}
	value, err := s.kv.Get(ctx, key)
	if err != nil {
		return run{}, false, &storeError{op: "read run", key: key, err: err}
	}
	if value == nil {
		return run{}, false, nil
	}
	r, err := decodeRun(schedule, kind, due.UTC().Format(time.RFC3339), value)
	if err != nil {
		return run{}, false, &storeError{op: "decode run", key: key, err: err}
	}
	return r, true, nil
}

// list returns the records of one schedule and kind, the newest slot first.
// One record that cannot be read fails the whole list: retention and the
// removal of old records decide by what is in it.
func (s *runStore) list(ctx context.Context, schedule string, kind runKind) ([]run, error) {
	prefix, err := runsPrefix(schedule, kind)
	if err != nil {
		return nil, err
	}
	var runs []run
	err = s.kv.Scan(ctx, prefix, func(key string, value []byte) error {
		r, err := decodeRun(schedule, kind, strings.TrimPrefix(key, prefix), value)
		if err != nil {
			return &storeError{op: "decode run", key: key, err: err}
		}
		runs = append(runs, r)
		return nil
	})
	if err != nil {
		return nil, &storeError{op: "list runs", key: prefix, err: err}
	}
	slices.SortFunc(runs, func(a, b run) int { return b.Due.Compare(a.Due) })
	return runs, nil
}

// removeOld removes, under c, the records of one schedule and kind beyond the
// newest maxFinishedRuns that hold no capture at the destination. A record
// that may still hold one is never removed and does not count. It returns how
// many it removed.
func (s *runStore) removeOld(ctx context.Context, c *claim, schedule string, kind runKind) (int, error) {
	if err := checkClaim(c, kind); err != nil {
		return 0, err
	}
	runs, err := s.list(ctx, schedule, kind)
	if err != nil {
		return 0, err
	}
	var old []kvstore.KV
	kept := 0
	for i := range runs {
		if runs[i].holdsCapture() {
			continue
		}
		if kept < maxFinishedRuns {
			kept++
			continue
		}
		key, err := runKey(schedule, kind, runs[i].Due)
		if err != nil {
			return 0, err
		}
		old = append(old, kvstore.KV{Key: key, Delete: true})
	}
	removed := 0
	for batch := range slices.Chunk(old, removeBatch) {
		if err := c.write(ctx, batch); err != nil {
			return removed, err
		}
		removed += len(batch)
	}
	return removed, nil
}

// checkClaim refuses a write of a kind's records under the other claim, whose
// holder may be another member.
func checkClaim(c *claim, kind runKind) error {
	name, ok := kind.claim()
	if !ok {
		return &recordError{field: "kind", reason: "is not known"}
	}
	if c.name != name {
		return &recordError{field: "kind", reason: "is not written under the " + string(c.name) + " claim"}
	}
	return nil
}
