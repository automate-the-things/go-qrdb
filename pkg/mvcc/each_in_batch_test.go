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

package mvcc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// errEachFault is the fault eachFaultBatch's reads report.
var errEachFault = errors.New("injected read fault")

// eachFaultBatch is a real batch whose reads fail on demand: the scan of the
// metadata namespace when failMeta is set, and the read of a key's data
// entries, by an iterator or by a Get of one entry, when its prefix is
// failData.
type eachFaultBatch struct {
	storage.Batch
	failMeta bool
	failData []byte
}

func (b *eachFaultBatch) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	switch {
	case b.failMeta && bytes.Equal(opts.LowerBound, MetaLowerBound()):
		return failingIterator{Iterator: b.Batch.NewIterator(opts)}
	case b.failData != nil && bytes.Equal(opts.LowerBound, b.failData):
		return eachFaultIterator{Iterator: b.Batch.NewIterator(opts)}
	}
	return b.Batch.NewIterator(opts)
}

func (b *eachFaultBatch) Get(key []byte) ([]byte, error) {
	if b.failData != nil && bytes.HasPrefix(key, b.failData) {
		return nil, errEachFault
	}
	return b.Batch.Get(key)
}

// eachFaultIterator finds nothing and reports errEachFault.
type eachFaultIterator struct{ storage.Iterator }

func (eachFaultIterator) Seek([]byte) bool { return false }
func (eachFaultIterator) Error() error     { return errEachFault }

// eachKeys visits [start, end) at rev through batch and returns the keys and
// values seen.
func eachKeys(t *testing.T, s *Store, batch storage.Batch, rev int64, withValue bool) ([]string, []string, error) {
	t.Helper()
	var keys, values []string
	err := s.EachInBatchAt(batch, rev, []byte("a"), []byte("z"), withValue, func(kv *service.KeyValue) bool {
		keys = append(keys, string(kv.Key))
		values = append(values, string(kv.Value))
		return true
	})
	return keys, values, err
}

// TestEachInBatchAt_SkipsKeysAbsentAtRevision: a key created after the read's
// revision is not visited, and the scan goes on to the keys live at it.
func TestEachInBatchAt_SkipsKeysAbsentAtRevision(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"b", "c"} {
		if _, err := s.Put([]byte(k), []byte("v"+k), 0); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	atB := s.CurrentRevision() - 1
	if _, err := s.Put([]byte("a"), []byte("va"), 0); err != nil {
		t.Fatalf("Put a: %v", err)
	}
	batch := s.Storage().Batch()
	defer func() { _ = batch.Close() }()

	keys, values, err := eachKeys(t, s, batch, atB, true)
	if err != nil {
		t.Fatalf("EachInBatchAt: %v", err)
	}
	if len(keys) != 1 || keys[0] != "b" || values[0] != "vb" {
		t.Fatalf("at the revision of b's put visited %q = %q, want [b] = [vb]", keys, values)
	}
	keys, _, err = eachKeys(t, s, batch, s.CurrentRevision(), false)
	if err != nil {
		t.Fatalf("EachInBatchAt: %v", err)
	}
	if len(keys) != 3 || keys[0] != "a" || keys[1] != "b" || keys[2] != "c" {
		t.Fatalf("at the current revision visited %q, want [a b c]", keys)
	}
}

// TestEachInBatchAt_ReadFaultStopsTheScan: a key whose entries cannot be
// read is an error, not an absent key, and no key after it is visited.
func TestEachInBatchAt_ReadFaultStopsTheScan(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"a", "b", "c"} {
		if _, err := s.Put([]byte(k), []byte("v"), 0); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	batch := &eachFaultBatch{Batch: s.Storage().Batch(), failData: DataKeyPrefix([]byte("b"))}
	defer func() { _ = batch.Close() }()

	keys, _, err := eachKeys(t, s, batch, s.CurrentRevision(), false)
	if !errors.Is(err, errEachFault) {
		t.Fatalf("EachInBatchAt = %v, want the read fault", err)
	}
	if len(keys) != 1 || keys[0] != "a" {
		t.Fatalf("visited %q before the fault, want [a]", keys)
	}
}

// TestEachInBatchAt_ScanFaultIsAStoreError: a fault of the metadata scan is
// the range scan's StoreError, never an empty, successful answer.
func TestEachInBatchAt_ScanFaultIsAStoreError(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put([]byte("a"), []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	batch := &eachFaultBatch{Batch: s.Storage().Batch(), failMeta: true}
	defer func() { _ = batch.Close() }()

	keys, _, err := eachKeys(t, s, batch, s.CurrentRevision(), false)
	var se *StoreError
	if !errors.As(err, &se) || se.Op != "range scan" {
		t.Fatalf("EachInBatchAt = %T (%v), want a range scan StoreError", err, err)
	}
	if len(keys) != 0 {
		t.Fatalf("visited %q through a failing scan, want none", keys)
	}
}

// TestRangeInBatch_ReadFaultsAreErrors: a paged range whose key cannot be
// read, and a paged or whole range whose metadata scan fails, answer an
// error and no keys, never a short page.
func TestRangeInBatch_ReadFaultsAreErrors(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"a", "b", "c"} {
		if _, err := s.Put([]byte(k), []byte("v"), 0); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	page := service.WithPage(service.RangePage{Limit: 2})

	dataFault := &eachFaultBatch{Batch: s.Storage().Batch(), failData: DataKeyPrefix([]byte("b"))}
	defer func() { _ = dataFault.Close() }()
	if kvs, _, _, err := s.RangeInBatch(dataFault, []byte("a"), []byte("z"), page); !errors.Is(err, errEachFault) || kvs != nil {
		t.Fatalf("paged RangeInBatch over an unreadable key = %d keys, %v; want none and the read fault", len(kvs), err)
	}

	scanFault := &eachFaultBatch{Batch: s.Storage().Batch(), failMeta: true}
	defer func() { _ = scanFault.Close() }()
	for name, opts := range map[string][]service.RangeOption{"paged": {page}, "whole": nil} {
		kvs, _, _, err := s.RangeInBatch(scanFault, []byte("a"), []byte("z"), opts...)
		var se *StoreError
		if !errors.As(err, &se) || se.Op != "range scan" || kvs != nil {
			t.Fatalf("%s RangeInBatch through a failing scan = %d keys, %T (%v); want none and a range scan StoreError", name, len(kvs), err, err)
		}
	}
}
