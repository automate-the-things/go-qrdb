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

import "io"

// SaveSnapshot delegates snapshot serialization to the backend.
func (k *KVStateMachine) SaveSnapshot(w io.Writer, stopper <-chan struct{}) error {
	return k.backend.SaveSnapshot(w, stopper)
}

// RecoverSnapshot delegates snapshot recovery to the backend, holding
// batch exclusively for the whole recovery (go-qrdb#584, same class as
// GetHash's own fix): GetHash takes batch.Lock() too, and without this a
// hash could land mid-recovery, a state no replica settles in, same
// reasoning as a hash mid-Update.
//
// The snapshot carries the lease table, so the Lessor is rebuilt from it
// before any entry applies over the recovered state.
func (k *KVStateMachine) RecoverSnapshot(r io.Reader, stopper <-chan struct{}) error {
	k.batch.Lock()
	defer k.batch.Unlock()
	if err := k.backend.RecoverSnapshot(r, stopper); err != nil {
		return err
	}
	return k.restoreLessor()
}

// GetHash computes an xxhash64 over the replicated records, between
// batches: it waits for a batch Update is applying, so the hash is of the
// state after the whole batch. The applied-index marker is left out: it
// changes with every entry, and an entry that writes nothing (a lease
// keep-alive) must leave the hash unchanged.
func (k *KVStateMachine) GetHash() (uint64, error) {
	k.batch.Lock()
	defer k.batch.Unlock()
	return xxhashRecords(func(fn RecordVisitor) error {
		_, err := k.visitState(fn)
		return err
	})
}

// Close delegates resource cleanup to the backend.
func (k *KVStateMachine) Close() error {
	return k.backend.Close()
}
