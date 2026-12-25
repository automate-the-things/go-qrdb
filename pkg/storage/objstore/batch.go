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

package objstore

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// newBatch creates a batch that buffers writes, serves reads through them,
// and commits them atomically via the commit journal: the whole batch is
// durably published to a single journal object BEFORE any per-key object is
// touched, then applied, then the journal is cleared. A crash at any point
// leaves either none of the batch (journal never published) or, after
// Open-time recovery, all of it (journal replayed) — the all-or-nothing
// contract raft state-machine storage requires, matching the file backend.
func newBatch(e *Engine) storage.Batch {
	return storage.NewBufferedBatch(e, e.commitBufferedOps)
}

// commitBufferedOps runs the journaled commit protocol for one batch.
//
// Every op is checked for an empty key BEFORE the journal is written: a
// refusal is a deterministic property of the op itself, so finding it only
// inside applyBufferedOps -- which runs AFTER the journal is already durable
// -- would leave a committed journal recovery can never get past (mirroring
// the file backend's commitBufferedOps). A transient fault is different: it
// can only be discovered by actually attempting the write, which is why
// applyBufferedOps's own errors still leave the journal in place for
// recovery to retry.
//
// Range deletes are expanded to single-key deletes before the journal is
// written (see expandRanges); a failure to list the keys they cover refuses
// the batch with nothing published.
func (e *Engine) commitBufferedOps(ops []storage.BufferedOp) (err error) {
	if len(ops) == 0 {
		return nil
	}
	for _, op := range ops {
		if len(op.Key) == 0 {
			return storage.ErrEmptyKey
		}
	}

	leave, err := e.enter()
	if err != nil {
		return err
	}
	defer leave()
	e.journalMu.Lock()
	defer e.journalMu.Unlock()

	// A commit an earlier failure left journaled is completed first: the
	// journal is one object, so publishing this one would overwrite it.
	if err := e.resolvePendingJournal(); err != nil {
		return err
	}
	// Holding writeMu exclusive from the publish to the failure keeps a Set
	// or Delete from checking for a pending commit before the failure and
	// writing after it, where the next write's replay would apply this
	// batch over it.
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if e.reclaimed {
		return &storage.ClosedError{}
	}
	ops, err = e.expandRanges(ops)
	if err != nil {
		return err
	}
	// From here a failure may leave this commit's journal published, so the
	// next write must resolve it before it is accepted.
	defer func() {
		if err != nil {
			e.journalPending.Store(true)
		}
	}()
	if err := e.writeJournal(encodeJournal(ops)); err != nil {
		return err
	}
	if err := e.applyBufferedOps(ops); err != nil {
		// The journal stays in place: the next write, or recovery at next
		// open, completes the commit, preserving all-or-nothing semantics
		// even when the in-process apply failed midway.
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
// The caller holds the write lock (journalMu and writeMu exclusive) until the batch is applied, so
// no key can enter a range after it is expanded. ops is returned as is when it
// holds no range delete, which spares that batch the listing.
func (e *Engine) expandRanges(ops []storage.BufferedOp) ([]storage.BufferedOp, error) {
	if !slices.ContainsFunc(ops, func(op storage.BufferedOp) bool { return op.Range }) {
		return ops, nil
	}
	keys, err := e.list(nil)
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

// applyBufferedOps writes a batch's operations to the engine in order. ops
// holds no range delete: a commit expands them (expandRanges) and a journal
// cannot record one. It
// runs under journalMu and writeMu held exclusive, from a commit or a
// journal replay, so it writes through put and remove rather than Set and
// Delete, which would wait on both to resolve the very journal being
// applied. Recovery at open runs it before the engine is shared, unlocked.
func (e *Engine) applyBufferedOps(ops []storage.BufferedOp) error {
	for _, op := range ops {
		if e.closed.Load() {
			return &storage.ClosedError{}
		}
		if len(op.Key) == 0 {
			return storage.ErrEmptyKey
		}
		if op.Deleted {
			if err := e.remove(op.Key); err != nil {
				return err
			}
			continue
		}
		if err := e.put(op.Key, op.Value); err != nil {
			return err
		}
	}
	return nil
}
