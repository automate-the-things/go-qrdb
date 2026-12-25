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
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strconv"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	memstore "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// capturingAdapter is what the concurrent and disk tiers share: the two-phase
// snapshot, the apply and the recovery.
type capturingAdapter interface {
	Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error
	Lookup(ctx context.Context, query interface{}) (interface{}, error)
	PrepareSnapshot() (interface{}, error)
	SaveSnapshot(ctx context.Context, snapshotCtx interface{}, w io.Writer, stopper <-chan struct{}) error
	RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error
	Close(ctx context.Context) error
}

// capturingAdapters names a constructor for each adapter whose snapshot is
// taken in two phases; the disk adapter once per kind of storage.
func capturingAdapters() map[string]func(t *testing.T) capturingAdapter {
	disk := func(open func(t *testing.T) (storage.Storage, error)) func(t *testing.T) capturingAdapter {
		return func(t *testing.T) capturingAdapter {
			t.Helper()
			st, err := open(t)
			require.NoError(t, err)
			return newDiskAdapter(st)
		}
	}
	return map[string]func(t *testing.T) capturingAdapter{
		"concurrent": func(*testing.T) capturingAdapter {
			return &ConcurrentAdapter{KVStateMachine: NewKVStateMachine(NewConcurrentBackend())}
		},
		"highperf": func(*testing.T) capturingAdapter {
			b := NewHighPerfBackend(nil)
			return &HighPerfAdapter{KVStateMachine: NewKVStateMachine(b), backend: b}
		},
		"disk/memory": disk(func(*testing.T) (storage.Storage, error) { return memstore.NewStorage(), nil }),
		"disk/file":   disk(func(t *testing.T) (storage.Storage, error) { return filestore.New(t.TempDir()) }),
		"disk/pebble": disk(func(t *testing.T) (storage.Storage, error) {
			return pebblestore.New(pebblestore.TestConfig(t.TempDir()))
		}),
	}
}

// applyPutAt applies a put of key=value at index.
func applyPutAt(t *testing.T, a capturingAdapter, index uint64, key, value string) {
	t.Helper()
	entries := []sm.Entry{{Index: index, Cmd: buildPutCmd([]byte(key), []byte(value))}}
	require.NoError(t, a.Update(context.Background(), entries, make([]sm.Result, 1)))
}

// lookupValue reads key through the adapter's Lookup; nil means absent.
func lookupValue(t *testing.T, a capturingAdapter, key string) []byte {
	t.Helper()
	got, err := a.Lookup(context.Background(), []byte(key))
	require.NoError(t, err)
	if got == nil {
		return nil
	}
	val, ok := got.([]byte)
	require.True(t, ok, "lookup of %q returned %T", key, got)
	return val
}

// TestAdapters_SnapshotIsAsOfPrepare: go-quicraft resumes Update as soon as
// PrepareSnapshot returns and labels the snapshot with the index applied then,
// so an entry applied before SaveSnapshot must not be in the stream -- the
// replica that restores it applies that entry again.
func TestAdapters_SnapshotIsAsOfPrepare(t *testing.T) {
	for name, open := range capturingAdapters() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			src := open(t)
			defer func() { require.NoError(t, src.Close(ctx)) }()

			applyPutAt(t, src, 1, "a", "1")
			applyPutAt(t, src, 2, "gone", "kept in the snapshot")
			snapCtx, err := src.PrepareSnapshot()
			require.NoError(t, err)

			// A new key, an overwrite and a delete, all after the capture.
			applyPutAt(t, src, 3, "b", "2")
			applyPutAt(t, src, 4, "a", "9")
			del := []sm.Entry{{Index: 5, Cmd: buildDeleteCmd([]byte("gone"))}}
			require.NoError(t, src.Update(ctx, del, make([]sm.Result, 1)))
			require.Nil(t, lookupValue(t, src, "gone"))

			var buf bytes.Buffer
			require.NoError(t, src.SaveSnapshot(ctx, snapCtx, &buf, nil))

			dst := open(t)
			defer func() { require.NoError(t, dst.Close(ctx)) }()
			require.NoError(t, dst.RecoverFromSnapshot(ctx, &buf, nil))

			assert.Nil(t, lookupValue(t, dst, "b"), "a write applied after PrepareSnapshot is in the snapshot")
			assert.Equal(t, "1", string(lookupValue(t, dst, "a")))
			assert.Equal(t, "kept in the snapshot", string(lookupValue(t, dst, "gone")))

			if d, ok := dst.(*DiskAdapter); ok {
				applied, err := d.Open(ctx, "", nil)
				require.NoError(t, err)
				assert.Equal(t, uint64(2), applied, "the applied marker is not the index the snapshot was prepared at")
			}
		})
	}
}

// TestAdapters_SaveSnapshotRefusesOtherContexts: only an unused context of
// PrepareSnapshot's names a captured state. Anything else must fail rather
// than write the state as it is now, and must leave the writer untouched.
func TestAdapters_SaveSnapshotRefusesOtherContexts(t *testing.T) {
	for name, open := range capturingAdapters() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			a := open(t)
			defer func() { require.NoError(t, a.Close(ctx)) }()
			applyPutAt(t, a, 1, "a", "1")

			used, err := a.PrepareSnapshot()
			require.NoError(t, err)
			require.NoError(t, a.SaveSnapshot(ctx, used, io.Discard, nil))

			for what, snapCtx := range map[string]interface{}{
				"nil":              nil,
				"a nil capture":    (*preparedSnapshot)(nil),
				"another type":     "disk-snapshot",
				"one saved before": used,
			} {
				var buf bytes.Buffer
				err := a.SaveSnapshot(ctx, snapCtx, &buf, nil)
				var se *SnapshotError
				require.ErrorAs(t, err, &se, what)
				var ide *IncompleteDataError
				require.ErrorAs(t, err, &ide, what)
				assert.Zero(t, buf.Len(), what)
			}
		})
	}
}

// TestAdapters_SnapshotStreamFormat pins the bytes of the stream: a replica of
// an earlier version restores it.
func TestAdapters_SnapshotStreamFormat(t *testing.T) {
	record := func(key, value string) []byte {
		out := binary.LittleEndian.AppendUint32(nil, uint32(len(key)))
		out = append(out, key...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(value)))
		return append(out, value...)
	}
	marker := record(diskMetaKeyLastApplied, string(encodeAppliedIndex(7)))
	put := record("key", "value")

	for name, open := range capturingAdapters() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			a := open(t)
			defer func() { require.NoError(t, a.Close(ctx)) }()
			applyPutAt(t, a, 7, "key", "value")

			snapCtx, err := a.PrepareSnapshot()
			require.NoError(t, err)
			var buf bytes.Buffer
			require.NoError(t, a.SaveSnapshot(ctx, snapCtx, &buf, nil))

			// The order of the records is the backend's own.
			count := []byte{2, 0, 0, 0}
			assert.Contains(t, []string{
				string(bytes.Join([][]byte{count, marker, put}, nil)),
				string(bytes.Join([][]byte{count, put, marker}, nil)),
			}, buf.String())
		})
	}
}

// TestAdapters_UpdateRunsWhileSaving applies entries while a prepared snapshot
// is written, as go-quicraft does; none of them may reach the stream.
func TestAdapters_UpdateRunsWhileSaving(t *testing.T) {
	const before, after = 50, 200
	for name, open := range capturingAdapters() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			src := open(t)
			defer func() { require.NoError(t, src.Close(ctx)) }()
			for i := range before {
				applyPutAt(t, src, uint64(i+1), "k"+strconv.Itoa(i), "old")
			}
			snapCtx, err := src.PrepareSnapshot()
			require.NoError(t, err)

			var buf bytes.Buffer
			var saveErr error
			var wg sync.WaitGroup
			wg.Go(func() { saveErr = src.SaveSnapshot(ctx, snapCtx, &buf, nil) })
			for i := range after {
				applyPutAt(t, src, uint64(before+i+1), "k"+strconv.Itoa(i), "new")
			}
			wg.Wait()
			require.NoError(t, saveErr)

			dst := open(t)
			defer func() { require.NoError(t, dst.Close(ctx)) }()
			require.NoError(t, dst.RecoverFromSnapshot(ctx, &buf, nil))
			for i := range after {
				want := ""
				if i < before {
					want = "old"
				}
				require.Equal(t, want, string(lookupValue(t, dst, "k"+strconv.Itoa(i))), "k%d", i)
			}
		})
	}
}

// snapCountStorage counts the snapshots taken of it and not yet closed.
type snapCountStorage struct {
	*memStorage
	open    int
	snapErr error
	closed  error // what closing a snapshot returns
}

func (s *snapCountStorage) Snapshot() (storage.Snapshot, error) {
	if s.snapErr != nil {
		return nil, s.snapErr
	}
	s.open++
	return &countedSnapshot{memStorage: s.clone(), owner: s}, nil
}

type countedSnapshot struct {
	*memStorage
	owner *snapCountStorage
}

func (s *countedSnapshot) Close() error {
	s.owner.open--
	return s.owner.closed
}

// failNthWriter fails its write number n, counting from zero.
type failNthWriter struct{ n int }

func (w *failNthWriter) Write(p []byte) (int, error) {
	if w.n == 0 {
		return 0, io.ErrClosedPipe
	}
	w.n--
	return len(p), nil
}

// panicWriter panics on its first write.
type panicWriter struct{}

func (panicWriter) Write([]byte) (int, error) { panic("writer panicked") }

// TestDiskAdapter_ReleasesCaptureOnEveryPath: a storage snapshot left open
// pins what it reads and fails the close of a Pebble store.
func TestDiskAdapter_ReleasesCaptureOnEveryPath(t *testing.T) {
	ctx := context.Background()
	prepared := func(t *testing.T) (*DiskAdapter, *snapCountStorage, interface{}) {
		t.Helper()
		st := &snapCountStorage{memStorage: newMemStorage()}
		a := newDiskAdapter(st)
		applyPutAt(t, a, 1, "a", "1")
		snapCtx, err := a.PrepareSnapshot()
		require.NoError(t, err)
		require.Equal(t, 1, st.open)
		return a, st, snapCtx
	}

	t.Run("saved", func(t *testing.T) {
		a, st, snapCtx := prepared(t)
		require.NoError(t, a.SaveSnapshot(ctx, snapCtx, io.Discard, nil))
		assert.Zero(t, st.open)
		require.NoError(t, a.Close(ctx))
		assert.Zero(t, st.open, "closed twice")
	})
	t.Run("write fails", func(t *testing.T) {
		// The count, then the length and the bytes of a key and a value.
		for failAt := range 5 {
			a, st, snapCtx := prepared(t)
			err := a.SaveSnapshot(ctx, snapCtx, &failNthWriter{n: failAt}, nil)
			var se *SnapshotError
			require.ErrorAs(t, err, &se, "write %d", failAt)
			require.ErrorIs(t, err, io.ErrClosedPipe, "write %d", failAt)
			assert.Zero(t, st.open, "write %d", failAt)
		}
	})
	t.Run("stopped", func(t *testing.T) {
		a, st, snapCtx := prepared(t)
		stopper := make(chan struct{})
		close(stopper)
		require.ErrorIs(t, a.SaveSnapshot(ctx, snapCtx, io.Discard, stopper), context.Canceled)
		assert.Zero(t, st.open)
	})
	t.Run("writer panics", func(t *testing.T) {
		a, st, snapCtx := prepared(t)
		require.Panics(t, func() { _ = a.SaveSnapshot(ctx, snapCtx, panicWriter{}, nil) })
		assert.Zero(t, st.open)
	})
	t.Run("never saved", func(t *testing.T) {
		a, st, snapCtx := prepared(t)
		require.NoError(t, a.Close(ctx))
		assert.Zero(t, st.open)

		// A closed snapshot can read as empty, so saving it now must fail.
		var buf bytes.Buffer
		var ide *IncompleteDataError
		require.ErrorAs(t, a.SaveSnapshot(ctx, snapCtx, &buf, nil), &ide)
		assert.Zero(t, buf.Len())
	})
	t.Run("release fails", func(t *testing.T) {
		cause := errors.New("close failed")
		a, st, snapCtx := prepared(t)
		st.closed = cause
		require.ErrorIs(t, a.SaveSnapshot(ctx, snapCtx, io.Discard, nil), cause)

		a, st, _ = prepared(t)
		st.closed = cause
		require.ErrorIs(t, a.Close(ctx), cause)
	})
}

// TestDiskAdapter_ClosesPebbleOverUnsavedCapture: Pebble refuses a clean close
// over an open snapshot.
func TestDiskAdapter_ClosesPebbleOverUnsavedCapture(t *testing.T) {
	st, err := pebblestore.New(pebblestore.TestConfig(t.TempDir()))
	require.NoError(t, err)
	a := newDiskAdapter(st)
	applyPutAt(t, a, 1, "a", "1")
	_, err = a.PrepareSnapshot()
	require.NoError(t, err)
	require.NoError(t, a.Close(context.Background()))
}

// TestPrepareSnapshot_Refusals: a state that cannot be captured fails at
// PrepareSnapshot; no save may fall back to the state of a later moment.
func TestPrepareSnapshot_Refusals(t *testing.T) {
	cause := errors.New("snapshot failed")
	st := &snapCountStorage{memStorage: newMemStorage(), snapErr: cause}
	snapCtx, err := newDiskAdapter(st).PrepareSnapshot()
	require.ErrorIs(t, err, cause)
	assert.Nil(t, snapCtx)
	var se *SnapshotError
	require.ErrorAs(t, NewDiskBackend(st).SaveSnapshot(io.Discard, nil), &se)
	assert.Equal(t, "prepare", se.Op)

	// A backend that cannot capture.
	a := &ConcurrentAdapter{KVStateMachine: NewKVStateMachine(NewStandardBackend())}
	snapCtx, err = a.PrepareSnapshot()
	var unavailable *ServiceNotConfiguredError
	require.ErrorAs(t, err, &unavailable)
	assert.Nil(t, snapCtx)
}
