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

package file

import (
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// newBatch creates a batch that buffers writes, serves reads through
// them, and commits them atomically via the commit journal: the whole
// batch is durably published to a single journal file BEFORE any per-key
// file is touched, then applied, then the journal is cleared. A crash at
// any point leaves either none of the batch (journal never published) or,
// after Open-time recovery, all of it (journal replayed) — the
// all-or-nothing contract raft state-machine storage requires.
func newBatch(e *Engine) storage.Batch {
	return storage.NewBufferedBatch(e, e.commitBufferedOps)
}

// commitBufferedOps runs the journaled commit protocol for one batch.
//
// Every op is checked with checkKey BEFORE the journal is written — not
// folded into the loop inside applyBufferedOps, which runs AFTER the journal
// is already durable. A refusal is a DETERMINISTIC property of the op
// itself: every replica refuses the identical op the identical way, and
// retrying it after a crash can never make it succeed. Writing the journal
// first and finding the refusal only inside applyBufferedOps left a
// committed journal recovery could never get past: recoverJournal replays
// it at the next Open by calling this same apply path, hits the identical
// refusal again, and fails the open — permanently, since nothing about a
// deterministic refusal changes between restarts (go-qrdb#592 B2/B3). A
// transient fault (disk full, a permissions change) is different: it can
// only be discovered by actually attempting the write, which is why
// applyBufferedOps's own errors still leave the journal in place for
// recovery to retry — retrying is exactly right for a fault that might not
// recur.
//
// Range deletes are expanded to single-key deletes before the journal is
// written (see expandRanges); a failure to list the keys they cover refuses
// the batch with nothing published.
//
// So does a record-name key file the store cannot read (checkRecordNameKey):
// no record of the batch could be named, and its journal would fail every
// later write and open.
//
// The commit holds the engine's write lock throughout (see Engine), which is
// what keeps two commits -- in this process or another -- from interleaving
// publish/apply/clear on the single journal file.
func (e *Engine) commitBufferedOps(ops []storage.BufferedOp) (err error) {
	if len(ops) == 0 {
		return nil
	}
	for _, op := range ops {
		if err := checkKey(op.Key); err != nil {
			return err
		}
	}

	if err := e.lockWrites(); err != nil {
		return err
	}
	defer func() { err = e.unlockWrites(err) }()

	if err := e.checkRecordNameKey(); err != nil {
		return err
	}
	ops, err = e.expandRanges(ops)
	if err != nil {
		return err
	}
	if err := e.writeJournal(encodeJournal(ops)); err != nil {
		return err
	}
	if err := e.applyBufferedOps(ops); err != nil {
		// The journal stays in place: recovery at next open completes
		// the commit, preserving all-or-nothing semantics even when the
		// in-process apply failed midway.
		return err
	}
	return e.clearJournal()
}

// expandRanges returns ops with every range delete replaced, at its place in
// the order, by a delete of each key it removes: the committed keys it covers
// and the ones an earlier operation of the batch wrote. The journal's records
// are single-key sets and deletes, so a replay of the expanded batch removes
// exactly what the commit does, and any version of the engine can replay it.
//
// The caller holds the write lock until the batch is applied, so
// no key can enter a range after it is expanded. ops is returned as is when it
// holds no range delete, which spares that batch the listing.
func (e *Engine) expandRanges(ops []storage.BufferedOp) ([]storage.BufferedOp, error) {
	if !slices.ContainsFunc(ops, func(op storage.BufferedOp) bool { return op.Range }) {
		return ops, nil
	}
	keys, err := e.List(nil)
	if err != nil {
		return nil, err
	}
	live := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		live[string(key)] = struct{}{}
	}
	expanded := make([]storage.BufferedOp, 0, len(ops))
	for _, op := range ops {
		if !op.Range {
			if op.Deleted {
				delete(live, string(op.Key))
			} else {
				live[string(op.Key)] = struct{}{}
			}
			expanded = append(expanded, op)
			continue
		}
		if err := storage.ValidateRange(op.Key, op.RangeEnd); err != nil {
			return nil, err
		}
		start, end := string(op.Key), string(op.RangeEnd)
		for key := range live {
			if key < start || (end != "" && key >= end) {
				continue
			}
			delete(live, key)
			expanded = append(expanded, storage.BufferedOp{Key: []byte(key), Deleted: true})
		}
	}
	return expanded, nil
}

// applyConcurrency bounds how many records one commit writes at once. Every
// record costs a file fsync and a directory fsync, so a commit of K keys
// applied one after another waited 2K fsyncs in a row; issued together they
// overlap in the device queue and the commit waits roughly one. The bound
// keeps a large batch from opening thousands of descriptors at once. It is a
// property of the write path, not a tuning knob.
const applyConcurrency = 32

// applyBufferedOps writes a batch's operations to the engine. Each Set/Delete
// is individually durable (see Engine.Set). The caller holds the write lock
// -- a commit, or open-time recovery -- so the unlocked set and del are used,
// and nothing returns until every write has finished, so no write outlives the
// lock or the journal that covers it.
//
// ops holds no range delete: a commit expands them (expandRanges) and a
// journal cannot record one. The batch is reduced to the last operation per
// key -- the state applying every operation in order would leave -- and the
// distinct keys, which share no file, are written concurrently. A failure
// leaves the journal in place: recovery replays the whole batch.
func (e *Engine) applyBufferedOps(ops []storage.BufferedOp) error {
	var g errgroup.Group
	g.SetLimit(applyConcurrency)
	for _, op := range lastOpPerKey(ops) {
		g.Go(func() error {
			if op.Deleted {
				return e.del(op.Key)
			}
			return e.set(op.Key, op.Value)
		})
	}
	return g.Wait()
}

// lastOpPerKey returns ops reduced to the final operation on each key, in the
// order those final operations appear. A batch that touches each key once is
// returned as is.
func lastOpPerKey(ops []storage.BufferedOp) []storage.BufferedOp {
	last := make(map[string]int, len(ops))
	for i, op := range ops {
		last[string(op.Key)] = i
	}
	if len(last) == len(ops) {
		return ops
	}
	final := make([]storage.BufferedOp, 0, len(last))
	for i, op := range ops {
		if last[string(op.Key)] == i {
			final = append(final, op)
		}
	}
	return final
}
