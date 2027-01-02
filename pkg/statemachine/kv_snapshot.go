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
	"errors"
	"io"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/internal/snapshotinstall"
)

// snapshotCapture is a backend's state as it stood at one moment, held until
// it is written out or thrown away.
type snapshotCapture interface {
	// write puts the captured records on w in the snapshot stream's format:
	// [count:4 LE], then [keyLen:4 LE][key][valueLen:4 LE][value] per record.
	write(w io.Writer, stopper <-chan struct{}) error

	// release gives back what the capture holds. A second call does nothing.
	release() error
}

// snapshotCapturer is a backend whose state can be captured in one step and
// written out in another while writes go on. A state machine over a backend
// without it cannot prepare a snapshot and says so (prepareSnapshot).
type snapshotCapturer interface {
	captureSnapshot() (snapshotCapture, error)
}

// Every backend under an adapter with a two-phase snapshot captures.
var (
	_ snapshotCapturer = (*ConcurrentBackend)(nil)
	_ snapshotCapturer = (*HighPerfBackend)(nil)
	_ snapshotCapturer = (*DiskBackend)(nil)
)

// preparedSnapshot is the context PrepareSnapshot hands to go-quicraft and
// SaveSnapshot gets back. It is good for one save.
type preparedSnapshot struct {
	capture snapshotCapture
	used    atomic.Bool
}

// prepareSnapshot captures the state between two batches. go-quicraft holds
// Update back until it returns, labels the snapshot with the index applied at
// that moment, and lets Update go on before and during savePrepared.
//
// The capture is released by savePrepared, however that ends. go-quicraft has
// no call for a context it drops without a save, so a dropped one is held
// until the garbage collector takes it (the in-memory backends) or the state
// machine closes (DiskBackend).
func (k *KVStateMachine) prepareSnapshot() (interface{}, error) {
	capturer, ok := k.backend.(snapshotCapturer)
	if !ok {
		return nil, &SnapshotError{Op: "prepare", Inner: &ServiceNotConfiguredError{Service: "snapshot capture"}}
	}
	k.batch.Lock()
	defer k.batch.Unlock()
	capture, err := capturer.captureSnapshot()
	if err != nil {
		return nil, err
	}
	return &preparedSnapshot{capture: capture}, nil
}

// savePrepared writes the capture prepareSnapshot made and releases it on
// every path. A context that is not an unused one of prepareSnapshot's is
// refused before anything is written: the state as it is now is not the state
// the snapshot is labelled with.
func (k *KVStateMachine) savePrepared(snapshotCtx interface{}, w io.Writer, stopper <-chan struct{}) error {
	prepared, ok := snapshotCtx.(*preparedSnapshot)
	if !ok || prepared == nil {
		return &SnapshotError{Op: "save", Inner: &IncompleteDataError{Reason: "the context is not one PrepareSnapshot returned"}}
	}
	if prepared.used.Swap(true) {
		return &SnapshotError{Op: "save", Inner: &IncompleteDataError{Reason: "the prepared snapshot was already saved"}}
	}
	return writeAndRelease(prepared.capture, w, stopper)
}

// saveCaptured is Backend.SaveSnapshot for a capturing backend: a capture and
// its write in one call.
func saveCaptured(b snapshotCapturer, w io.Writer, stopper <-chan struct{}) error {
	capture, err := b.captureSnapshot()
	if err != nil {
		return err
	}
	return writeAndRelease(capture, w, stopper)
}

// writeAndRelease writes capture to w and releases it, also when the write
// fails, is stopped or panics.
func writeAndRelease(capture snapshotCapture, w io.Writer, stopper <-chan struct{}) (err error) {
	defer func() {
		if rerr := capture.release(); rerr != nil {
			err = errors.Join(err, &SnapshotError{Op: "release", Inner: rerr})
		}
	}()
	return capture.write(w, stopper)
}

// recordCapture is the capture of an in-memory backend. It holds a list of
// the records, sharing their values with the backend: a backend replaces a
// stored value and never changes one in place. It costs about 40 bytes a
// record, plus the values overwritten or deleted since, until it is released.
type recordCapture struct {
	recs []kvRecord
}

// captureShards lists the records of n map shards. The caller holds every
// shard's lock, so writers wait for one pass over the maps; no key or value
// is copied in it.
func captureShards(n int, data func(i int) map[string][]byte) *recordCapture {
	total := 0
	for i := range n {
		total += len(data(i))
	}
	recs := make([]kvRecord, 0, total)
	for i := range n {
		for k, v := range data(i) {
			recs = append(recs, kvRecord{key: k, value: v})
		}
	}
	return &recordCapture{recs: recs}
}

// write implements snapshotCapture.
func (c *recordCapture) write(w io.Writer, stopper <-chan struct{}) error {
	if err := writeSnapshotCount(w, len(c.recs)); err != nil {
		return err
	}
	for _, rec := range c.recs {
		if err := snapshotStopped(stopper); err != nil {
			return err
		}
		if err := writeSnapshotRecord(w, []byte(rec.key), rec.value); err != nil {
			return err
		}
	}
	return nil
}

// release implements snapshotCapture.
func (c *recordCapture) release() error {
	c.recs = nil
	return nil
}

// snapshotStopped returns the error of a save stopper has cancelled.
func snapshotStopped(stopper <-chan struct{}) error {
	select {
	case <-stopper:
		return &SnapshotError{Op: "save", Inner: context.Canceled}
	default:
		return nil
	}
}

// writeSnapshotCount writes the record count a snapshot stream opens with.
func writeSnapshotCount(w io.Writer, count int) error {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], uint32(count))
	if _, err := w.Write(buf[:]); err != nil {
		return &SnapshotError{Op: "save", Inner: err}
	}
	return nil
}

// writeSnapshotRecord writes one record of a snapshot stream.
func writeSnapshotRecord(w io.Writer, key, value []byte) error {
	var buf [4]byte
	for _, field := range [2][]byte{key, value} {
		binary.LittleEndian.PutUint32(buf[:], uint32(len(field)))
		if _, err := w.Write(buf[:]); err != nil {
			return &SnapshotError{Op: "save", Inner: err}
		}
		if _, err := w.Write(field); err != nil {
			return &SnapshotError{Op: "save", Inner: err}
		}
	}
	return nil
}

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
// before any entry applies over the recovered state. No watch event tells of
// the records the snapshot changed, so a recovery that succeeded is announced
// once batch is released (snapshotinstall.Done).
func (k *KVStateMachine) RecoverSnapshot(r io.Reader, stopper <-chan struct{}) error {
	if err := k.recoverSnapshot(r, stopper); err != nil {
		return err
	}
	snapshotinstall.Done()
	return nil
}

func (k *KVStateMachine) recoverSnapshot(r io.Reader, stopper <-chan struct{}) error {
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
