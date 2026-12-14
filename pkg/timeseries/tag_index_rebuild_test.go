//go:build qrdb_ts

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

package timeseries

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

var (
	errRebuildIter   = errors.New("iterator failed")
	errRebuildClose  = errors.New("iterator close failed")
	errRebuildSet    = errors.New("batch set failed")
	errRebuildCommit = errors.New("batch commit failed")
	errRebuildBClose = errors.New("batch close failed")
)

// rebuildFaultStorage wraps a storage.Storage and fails the one step of
// RebuildTagIndex its fields name, so each failure path runs against a real
// in-memory store.
type rebuildFaultStorage struct {
	storage.Storage
	iterErr, iterCloseErr        error
	setErr, commitErr, bCloseErr error
	rolledBack, batchClosed      *bool
}

func (s rebuildFaultStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return rebuildFaultIterator{Iterator: s.Storage.NewIterator(opts), err: s.iterErr, closeErr: s.iterCloseErr}
}

func (s rebuildFaultStorage) Batch() storage.Batch {
	return &rebuildFaultBatch{Batch: s.Storage.Batch(), fs: s}
}

type rebuildFaultIterator struct {
	storage.Iterator
	err, closeErr error
}

func (it rebuildFaultIterator) Error() error {
	if it.err != nil {
		return it.err
	}
	return it.Iterator.Error()
}

func (it rebuildFaultIterator) Close() error {
	cerr := it.Iterator.Close()
	if it.closeErr != nil {
		return it.closeErr
	}
	return cerr
}

type rebuildFaultBatch struct {
	storage.Batch
	fs rebuildFaultStorage
}

func (b *rebuildFaultBatch) Set(key, value []byte) error {
	if b.fs.setErr != nil {
		return b.fs.setErr
	}
	return b.Batch.Set(key, value)
}

func (b *rebuildFaultBatch) Rollback() error {
	if b.fs.rolledBack != nil {
		*b.fs.rolledBack = true
	}
	return b.Batch.Rollback()
}

func (b *rebuildFaultBatch) Commit() error {
	if b.fs.commitErr != nil {
		return b.fs.commitErr
	}
	return b.Batch.Commit()
}

func (b *rebuildFaultBatch) Close() error {
	if b.fs.batchClosed != nil {
		*b.fs.batchClosed = true
	}
	cerr := b.Batch.Close()
	if b.fs.bCloseErr != nil {
		return b.fs.bCloseErr
	}
	return cerr
}

// seedTaggedPoints writes two tagged points and one untagged point, then
// removes the whole tag index, as a standalone restore leaves it.
func seedTaggedPoints(t *testing.T) storage.Storage {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	s, err := New(stg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base := ts(2026, 3, 1, 12, 0, 0)
	if err := write(t, s, "cpu", 1, base, map[string]string{"host": "a", "dc": "east"}); err != nil {
		t.Fatalf("write a: %v", err)
	}
	if err := write(t, s, "mem", 2, base, map[string]string{"host": "b"}); err != nil {
		t.Fatalf("write b: %v", err)
	}
	if err := write(t, s, "disk", 3, base, nil); err != nil {
		t.Fatalf("write untagged: %v", err)
	}
	if err := stg.DeleteRange([]byte(KeyPrefixTagIndex), prefixEnd([]byte(KeyPrefixTagIndex))); err != nil {
		t.Fatalf("DeleteRange tag index: %v", err)
	}
	keys, err := stg.List([]byte(KeyPrefixTagIndex))
	if err != nil || len(keys) != 0 {
		t.Fatalf("tag index after delete = %d keys, err %v; want none", len(keys), err)
	}
	return stg
}

func tagIndexKeys(t *testing.T, stg storage.Storage) map[string]bool {
	t.Helper()
	keys, err := stg.List([]byte(KeyPrefixTagIndex))
	if err != nil {
		t.Fatalf("List tag index: %v", err)
	}
	got := make(map[string]bool, len(keys))
	for _, k := range keys {
		got[string(k)] = true
	}
	return got
}

// A restore that brought back points but no tag index gets every tag
// key:value of those points indexed again, and a second rebuild over an
// index already present leaves it unchanged.
func TestRebuildTagIndex_RebuildsFromPoints(t *testing.T) {
	stg := seedTaggedPoints(t)
	want := map[string]bool{
		KeyPrefixTagIndex + "host:a":  true,
		KeyPrefixTagIndex + "dc:east": true,
		KeyPrefixTagIndex + "host:b":  true,
	}
	for round := 1; round <= 2; round++ {
		if err := RebuildTagIndex(stg); err != nil {
			t.Fatalf("round %d: RebuildTagIndex: %v", round, err)
		}
		got := tagIndexKeys(t, stg)
		if len(got) != len(want) {
			t.Fatalf("round %d: tag index = %v, want %v", round, got, want)
		}
		for k := range want {
			if !got[k] {
				t.Fatalf("round %d: tag index lacks %q (have %v)", round, k, got)
			}
			v, err := stg.Get([]byte(k))
			if err != nil || !bytes.Equal(v, []byte{1}) {
				t.Fatalf("round %d: %q = %v, err %v; want [1]", round, k, v, err)
			}
		}
	}
}

// With no data point the rebuild writes nothing and never opens a batch.
func TestRebuildTagIndex_NoPointsOpensNoBatch(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	if err := stg.Set([]byte(KeyPrefixMetricIndex+"cpu"), []byte{1}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	closed := false
	if err := RebuildTagIndex(rebuildFaultStorage{Storage: stg, batchClosed: &closed}); err != nil {
		t.Fatalf("RebuildTagIndex: %v", err)
	}
	if closed {
		t.Fatal("a store with no point opened a batch")
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index = %v, want empty", got)
	}
}

// Untagged points alone leave nothing to index.
func TestRebuildTagIndex_UntaggedPointsOnly(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	s, err := New(stg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := write(t, s, "cpu", 1, ts(2026, 3, 1, 12, 0, 0), nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := RebuildTagIndex(stg); err != nil {
		t.Fatalf("RebuildTagIndex: %v", err)
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index = %v, want empty", got)
	}
}

// A point record that does not decode stops the rebuild with the decode
// error and writes no index entry.
func TestRebuildTagIndex_CorruptPointIsDecodeError(t *testing.T) {
	stg := seedTaggedPoints(t)
	if err := stg.Set([]byte(KeyPrefixPoints+"bad"), []byte{0x01}); err != nil {
		t.Fatalf("Set corrupt point: %v", err)
	}
	err := RebuildTagIndex(stg)
	var de *DecodeError
	if !errors.As(err, &de) {
		t.Fatalf("RebuildTagIndex = %v, want *DecodeError", err)
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index after a failed scan = %v, want empty", got)
	}
}

func TestRebuildTagIndex_IteratorErrorIsReturned(t *testing.T) {
	stg := seedTaggedPoints(t)
	err := RebuildTagIndex(rebuildFaultStorage{Storage: stg, iterErr: errRebuildIter})
	if !errors.Is(err, errRebuildIter) {
		t.Fatalf("RebuildTagIndex = %v, want %v", err, errRebuildIter)
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index after a failed scan = %v, want empty", got)
	}
}

func TestRebuildTagIndex_IteratorCloseErrorIsReturned(t *testing.T) {
	stg := seedTaggedPoints(t)
	err := RebuildTagIndex(rebuildFaultStorage{Storage: stg, iterCloseErr: errRebuildClose})
	if !errors.Is(err, errRebuildClose) {
		t.Fatalf("RebuildTagIndex = %v, want %v", err, errRebuildClose)
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index after a failed close = %v, want empty", got)
	}
}

// A staged write that fails rolls the batch back, closes it and returns a
// *WriteError wrapping the cause.
func TestRebuildTagIndex_SetErrorRollsBack(t *testing.T) {
	stg := seedTaggedPoints(t)
	rolledBack, closed := false, false
	err := RebuildTagIndex(rebuildFaultStorage{Storage: stg, setErr: errRebuildSet, rolledBack: &rolledBack, batchClosed: &closed})
	var we *WriteError
	if !errors.As(err, &we) || !errors.Is(err, errRebuildSet) {
		t.Fatalf("RebuildTagIndex = %v, want *WriteError wrapping %v", err, errRebuildSet)
	}
	if !rolledBack || !closed {
		t.Fatalf("rolledBack=%v closed=%v, want both", rolledBack, closed)
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index after a failed set = %v, want empty", got)
	}
}

func TestRebuildTagIndex_CommitErrorIsReturned(t *testing.T) {
	stg := seedTaggedPoints(t)
	closed := false
	err := RebuildTagIndex(rebuildFaultStorage{Storage: stg, commitErr: errRebuildCommit, batchClosed: &closed})
	if !errors.Is(err, errRebuildCommit) {
		t.Fatalf("RebuildTagIndex = %v, want %v", err, errRebuildCommit)
	}
	if !closed {
		t.Fatal("batch not closed after a failed commit")
	}
	if got := tagIndexKeys(t, stg); len(got) != 0 {
		t.Fatalf("tag index after a failed commit = %v, want empty", got)
	}
}

// A batch close that fails after a good commit is the rebuild's error; a
// close failure never hides an earlier commit failure.
func TestRebuildTagIndex_BatchCloseError(t *testing.T) {
	stg := seedTaggedPoints(t)
	err := RebuildTagIndex(rebuildFaultStorage{Storage: stg, bCloseErr: errRebuildBClose})
	if !errors.Is(err, errRebuildBClose) {
		t.Fatalf("RebuildTagIndex = %v, want %v", err, errRebuildBClose)
	}
	if got := tagIndexKeys(t, stg); len(got) != 3 {
		t.Fatalf("tag index after commit = %v, want the 3 entries", got)
	}

	stg2 := seedTaggedPoints(t)
	err = RebuildTagIndex(rebuildFaultStorage{Storage: stg2, commitErr: errRebuildCommit, bCloseErr: errRebuildBClose})
	if !errors.Is(err, errRebuildCommit) || errors.Is(err, errRebuildBClose) {
		t.Fatalf("RebuildTagIndex = %v, want the commit error alone", err)
	}
}

func TestPrefixEnd(t *testing.T) {
	cases := []struct {
		in, want []byte
	}{
		{[]byte(KeyPrefixPoints), []byte("ts;")},
		{[]byte("a\xff"), []byte("b")},
		{[]byte("a\xff\xff"), []byte("b")},
		{[]byte("\xff\xff"), nil},
		{[]byte{}, nil},
	}
	for _, c := range cases {
		in := append([]byte(nil), c.in...)
		got := prefixEnd(c.in)
		if !bytes.Equal(got, c.want) || (c.want == nil) != (got == nil) {
			t.Fatalf("prefixEnd(%q) = %q, want %q", c.in, got, c.want)
		}
		if !bytes.Equal(c.in, in) {
			t.Fatalf("prefixEnd modified its input %q to %q", in, c.in)
		}
	}
}
