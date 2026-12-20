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

package vlog

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

var errSealedAcrossCopy = errors.New("barrier sealed across the copy")

// sealAcrossCopyReader hands out iterators whose positioned entry reads as a
// seal landing between Valid and the copy: Key and Value nil, the seal on
// Error.
type sealAcrossCopyReader struct {
	storage.Storage
}

func (r sealAcrossCopyReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return sealAcrossCopyIterator{Iterator: r.Storage.NewIterator(opts)}
}

type sealAcrossCopyIterator struct {
	storage.Iterator
}

func (sealAcrossCopyIterator) Key() []byte   { return nil }
func (sealAcrossCopyIterator) Value() []byte { return nil }
func (sealAcrossCopyIterator) Error() error  { return errSealedAcrossCopy }

// A head scan whose iterator loses its entry to a seal reports the seal as a
// table read failure, never a slice-bounds panic on the nil key.
func TestChain_Restore_SealAcrossHeadCopyReportsTheSeal(t *testing.T) {
	store := memory.NewStorage()
	if _, err := NewChain().Append(store, "acme", fixedRecord(0)); err != nil {
		t.Fatalf("Append: %v", err)
	}
	var tre *TableReadError
	err := NewChain().Restore(sealAcrossCopyReader{store})
	if !errors.As(err, &tre) || !errors.Is(err, errSealedAcrossCopy) {
		t.Fatalf("Restore error = %v, want *TableReadError wrapping the seal", err)
	}
}

// A log-table scan whose iterator loses its key to a seal reports the seal as
// a table read failure, not a corrupt table.
func TestRestoreLogs_SealAcrossKeyCopyIsAReadFailure(t *testing.T) {
	stg := memoryStorageWithRawKey(t, []byte(LogTablePrefix+"x"), []byte("v"))
	var tre *TableReadError
	_, err := restoreLogs(sealAcrossCopyReader{stg})
	if !errors.As(err, &tre) || !errors.Is(err, errSealedAcrossCopy) {
		t.Fatalf("restoreLogs error = %v, want *TableReadError wrapping the seal", err)
	}
}

// scribblingReader hands out iterators that hold the storage.Iterator
// contract to its letter: Key and Value return slices the iterator reuses, so
// Value overwrites the last key it returned and Error the last value.
type scribblingReader struct {
	storage.Storage
}

func (r scribblingReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &scribblingIterator{Iterator: r.Storage.NewIterator(opts)}
}

type scribblingIterator struct {
	storage.Iterator
	key, val []byte
}

func (it *scribblingIterator) Key() []byte {
	it.key = append(it.key[:0], it.Iterator.Key()...)
	return it.key
}

func (it *scribblingIterator) Value() []byte {
	for i := range it.key {
		it.key[i] = 0xFF
	}
	it.val = append(it.val[:0], it.Iterator.Value()...)
	return it.val
}

func (it *scribblingIterator) Error() error {
	for i := range it.val {
		it.val[i] = 0xFF
	}
	return it.Iterator.Error()
}

// Restore copies a head's key before it reads the value, and the value before
// any later iterator call, so an iterator that reuses its slices restores the
// same heads (Codex round 9 finding 13, #1804).
func TestChain_Restore_CopiesKeyAndValueBeforeLaterIteratorCalls(t *testing.T) {
	store := memory.NewStorage()
	if _, err := NewChain().Append(store, "acme", fixedRecord(0)); err != nil {
		t.Fatalf("Append: %v", err)
	}
	want := NewChain()
	if err := want.Restore(store); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	got := NewChain()
	if err := got.Restore(scribblingReader{store}); err != nil {
		t.Fatalf("Restore through a slice-reusing iterator: %v", err)
	}
	ws, wl, wd := want.Head("acme")
	gs, gl, gd := got.Head("acme")
	if ws != gs || wl != gl || wd != gd || ws == 0 {
		t.Fatalf("Head(acme) = %d/%d/%x, want %d/%d/%x", gs, gl, gd, ws, wl, wd)
	}
}
