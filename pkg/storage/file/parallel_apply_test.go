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
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// commitKeys commits one batch setting every key to value.
func commitKeys(t *testing.T, e *Engine, keys [][]byte, value []byte) error {
	t.Helper()
	b := e.Batch()
	defer func() { _ = b.Close() }()
	for _, k := range keys {
		if err := b.Set(k, value); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	return b.Commit()
}

func distinctKeys(n int) [][]byte {
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = []byte("parallel/" + strconv.Itoa(i))
	}
	return keys
}

// TestCommit_RecordSyncsOverlap: a commit's records are written together, so
// the commit waits about one directory sync for all of them rather than one
// per key in a row.
func TestCommit_RecordSyncsOverlap(t *testing.T) {
	// The records' directory syncs must run concurrently. The hook counts
	// the syncs in flight and holds each record's sync until a second one
	// has joined it, so a commit whose record syncs overlap passes however
	// slow the machine is, and one that syncs records one after another
	// never reaches two in flight.
	const n = 32
	root := memdir.TempDir(t)
	e, err := New(root)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	keys := distinctKeys(n)
	// The first commit creates the shard directories; the observed one only
	// replaces records, so every directory sync below the root is a record's.
	if err := commitKeys(t, e, keys, []byte("v1")); err != nil {
		t.Fatalf("warm-up commit: %v", err)
	}

	var (
		syncs, inFlight, maxInFlight atomic.Int32
		overlapOnce                  sync.Once
		overlapped                   = make(chan struct{})
		serial                       atomic.Bool
	)
	t.Cleanup(fsync.SetForTest(func(dir string) error {
		syncs.Add(1)
		// The journal publish and clear sync the root, one at a time by
		// design; only the records' syncs are held for company.
		if filepath.Clean(dir) == filepath.Clean(root) {
			return nil
		}
		now := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if now <= prev || maxInFlight.CompareAndSwap(prev, now) {
				break
			}
		}
		if now > 1 {
			overlapOnce.Do(func() { close(overlapped) })
		}
		select {
		case <-overlapped:
		case <-time.After(time.Minute):
			// Only a commit whose record syncs never overlap gets here:
			// release it so the test fails on the assertion, not by hanging.
			serial.Store(true)
		}
		return nil
	}))
	if err := commitKeys(t, e, keys, []byte("v2")); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if got := syncs.Load(); got < n {
		t.Fatalf("commit issued %d directory syncs, want at least one per record (%d)", got, n)
	}
	if got := maxInFlight.Load(); got < 2 || serial.Load() {
		t.Fatalf("at most %d record directory syncs were in flight at once, want them to overlap (at least 2)", got)
	}
	for _, k := range keys {
		if v, err := e.Get(k); err != nil || !bytes.Equal(v, []byte("v2")) {
			t.Fatalf("Get(%s) = %q, %v; want v2", k, v, err)
		}
	}
}

// TestCommit_FailedRecordSyncIsRecoveredFromTheJournal: when one record's
// sync fails while the others are in flight, Commit reports the failure and
// leaves the journal, and the next open replays the whole batch.
func TestCommit_FailedRecordSyncIsRecoveredFromTheJournal(t *testing.T) {
	dir := memdir.TempDir(t)
	e, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	keys := distinctKeys(16)
	if err := commitKeys(t, e, keys, []byte("v1")); err != nil {
		t.Fatalf("warm-up commit: %v", err)
	}

	failDir, _ := mustRecordPaths(t, e, keys[7])
	sentinel := errors.New("record directory sync failed")
	restore := fsync.SetForTest(func(d string) error {
		if d == failDir {
			return sentinel
		}
		return nil
	})
	err = commitKeys(t, e, keys, []byte("v2"))
	restore()
	if !errors.Is(err, sentinel) {
		t.Fatalf("Commit = %v, want the record's sync failure", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, journalFileName)); statErr != nil {
		t.Fatalf("the journal is gone after a failed apply, so recovery has nothing to replay: %v", statErr)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := New(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	for _, k := range keys {
		if v, err := reopened.Get(k); err != nil || !bytes.Equal(v, []byte("v2")) {
			t.Fatalf("after recovery Get(%s) = %q, %v; want v2", k, v, err)
		}
	}
}

// TestCommit_LastOperationOnAKeyWins: applying the distinct keys together
// leaves the same state as applying every operation in order.
func TestCommit_LastOperationOnAKeyWins(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })
	if err := e.Set([]byte("gone"), []byte("old")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	b := e.Batch()
	defer func() { _ = b.Close() }()
	steps := []func() error{
		func() error { return b.Set([]byte("kept"), []byte("first")) },
		func() error { return b.Delete([]byte("kept")) },
		func() error { return b.Set([]byte("kept"), []byte("last")) },
		func() error { return b.Set([]byte("gone"), []byte("new")) },
		func() error { return b.Delete([]byte("gone")) },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("batch op: %v", err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if v, err := e.Get([]byte("kept")); err != nil || !bytes.Equal(v, []byte("last")) {
		t.Fatalf("Get(kept) = %q, %v; want last", v, err)
	}
	if v, err := e.Get([]byte("gone")); err != nil || v != nil {
		t.Fatalf("Get(gone) = %q, %v; want deleted", v, err)
	}
}

func TestLastOpPerKey(t *testing.T) {
	op := func(k, v string, del bool) storage.BufferedOp {
		return storage.BufferedOp{Key: []byte(k), Value: []byte(v), Deleted: del}
	}
	t.Run("distinct keys are returned as is", func(t *testing.T) {
		ops := []storage.BufferedOp{op("a", "1", false), op("b", "", true)}
		got := lastOpPerKey(ops)
		if len(got) != 2 || &got[0] != &ops[0] {
			t.Fatalf("lastOpPerKey copied or changed a batch with no repeated key: %v", got)
		}
	})
	t.Run("a repeated key keeps only its last operation", func(t *testing.T) {
		ops := []storage.BufferedOp{
			op("a", "1", false), op("b", "1", false), op("a", "", true), op("c", "1", false), op("b", "2", false),
		}
		got := lastOpPerKey(ops)
		want := []storage.BufferedOp{op("a", "", true), op("c", "1", false), op("b", "2", false)}
		if len(got) != len(want) {
			t.Fatalf("lastOpPerKey = %v, want %v", got, want)
		}
		for i := range want {
			if !bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Value, want[i].Value) || got[i].Deleted != want[i].Deleted {
				t.Fatalf("lastOpPerKey[%d] = %+v, want %+v", i, got[i], want[i])
			}
		}
	})
}
