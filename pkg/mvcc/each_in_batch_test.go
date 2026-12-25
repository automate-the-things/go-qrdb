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

// errEachFault is the fault eachFaultBatch's iterators report.
var errEachFault = errors.New("injected iterator fault")

// eachFaultBatch is a real batch whose reads fail on demand: the scan of the
// metadata namespace when failMeta is set, the read of a key's data entries
// when its prefix is failData, and the point read of the key failGet.
type eachFaultBatch struct {
	storage.Batch
	failMeta bool
	failData []byte
	failGet  []byte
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

// eachFaultIterator finds nothing and reports errEachFault.
type eachFaultIterator struct{ storage.Iterator }

func (eachFaultIterator) Seek([]byte) bool { return false }
func (eachFaultIterator) Error() error     { return errEachFault }

func (b *eachFaultBatch) Get(key []byte) ([]byte, error) {
	if b.failGet != nil && bytes.Equal(key, b.failGet) {
		return nil, errEachFault
	}
	return b.Batch.Get(key)
}

// eachKeys visits [a, z) through batch and returns the keys and values seen.
func eachKeys(t *testing.T, s *Store, batch storage.Batch, withValue bool) ([]string, []string, error) {
	t.Helper()
	var keys, values []string
	err := s.EachLiveInBatch(batch, []byte("a"), []byte("z"), withValue, func(kv *service.KeyValue) bool {
		keys = append(keys, string(kv.Key))
		values = append(values, string(kv.Value))
		return true
	})
	return keys, values, err
}

// isRangeScanError reports whether err is the StoreError of a failed scan.
func isRangeScanError(err error) bool {
	var storeErr *StoreError
	return errors.As(err, &storeErr) && storeErr.Op == "range scan"
}

// TestEachInBatchAt_ReadsTheRequestedRevision: a visit at a past revision sees
// what RangeInBatchAt reads there: the value since overwritten and not the key
// written later, nor one deleted since, which has no metadata to be found by.
// Without values it carries the same metadata and no value.
func TestEachInBatchAt_ReadsTheRequestedRevision(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"a", "b", "d"} {
		if _, err := s.Put([]byte(k), []byte("v"+k), 0); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	past := s.CurrentRevision()
	if _, err := s.Put([]byte("a"), []byte("va2"), 0); err != nil {
		t.Fatalf("Put a: %v", err)
	}
	if _, err := s.Delete([]byte("b")); err != nil {
		t.Fatalf("Delete b: %v", err)
	}
	if _, err := s.Put([]byte("c"), []byte("vc"), 0); err != nil {
		t.Fatalf("Put c: %v", err)
	}
	batch := s.Storage().Batch()
	defer func() { _ = batch.Close() }()

	for _, tc := range []struct {
		rev       int64
		withValue bool
		want      string
	}{
		{past, true, "a=va d=vd "},
		{past, false, "a= d= "},
		{s.CurrentRevision(), true, "a=va2 c=vc d=vd "},
	} {
		var got string
		err := s.EachInBatchAt(batch, tc.rev, []byte("a"), []byte("z"), tc.withValue, func(kv *service.KeyValue) bool {
			if kv.ModRevision > tc.rev {
				t.Errorf("at revision %d: %s has mod revision %d", tc.rev, kv.Key, kv.ModRevision)
			}
			got += string(kv.Key) + "=" + string(kv.Value) + " "
			return true
		})
		if err != nil || got != tc.want {
			t.Errorf("at revision %d, values %v: visited %q, %v; want %q", tc.rev, tc.withValue, got, err, tc.want)
		}
	}

	visits := 0
	if err := s.EachInBatchAt(batch, past, []byte("a"), []byte("z"), false, func(*service.KeyValue) bool {
		visits++
		return false
	}); err != nil || visits != 1 {
		t.Errorf("a visit that stops: %d visits, %v; want 1", visits, err)
	}

	faulty := &eachFaultBatch{Batch: batch, failMeta: true}
	if err := s.EachInBatchAt(faulty, past, []byte("a"), []byte("z"), false, func(*service.KeyValue) bool { return true }); !isRangeScanError(err) {
		t.Errorf("a failed scan answered %v, want a range scan StoreError", err)
	}
}

// TestEachLiveInBatch_VisitsTheLiveState: the keys live now are visited with
// their current metadata and value, and a deleted key is not.
func TestEachLiveInBatch_VisitsTheLiveState(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"a", "b", "c"} {
		if _, err := s.Put([]byte(k), []byte("v"+k), 0); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	if _, err := s.Put([]byte("c"), []byte("vc2"), 0); err != nil {
		t.Fatalf("Put c: %v", err)
	}
	if _, err := s.Delete([]byte("b")); err != nil {
		t.Fatalf("Delete b: %v", err)
	}
	batch := s.Storage().Batch()
	defer func() { _ = batch.Close() }()

	var versions []int64
	err := s.EachLiveInBatch(batch, []byte("a"), []byte("z"), true, func(kv *service.KeyValue) bool {
		versions = append(versions, kv.Version)
		return true
	})
	if err != nil {
		t.Fatalf("EachLiveInBatch: %v", err)
	}
	keys, values, err := eachKeys(t, s, batch, true)
	if err != nil {
		t.Fatalf("EachLiveInBatch: %v", err)
	}
	if len(keys) != 2 || keys[0] != "a" || keys[1] != "c" || values[0] != "va" || values[1] != "vc2" {
		t.Fatalf("visited %q = %q, want [a c] = [va vc2]", keys, values)
	}
	if len(versions) != 2 || versions[0] != 1 || versions[1] != 2 {
		t.Fatalf("versions %v, want [1 2]", versions)
	}
}

// TestEachLiveInBatch_MetadataReadsNoValue: a visit without values never
// reads a value: a value that cannot be read fails only the visit that asks
// for it.
func TestEachLiveInBatch_MetadataReadsNoValue(t *testing.T) {
	s := newTestStore(t)
	res, err := s.Put([]byte("a"), []byte("va"), 0)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	batch := &eachFaultBatch{Batch: s.Storage().Batch(), failGet: EncodeDataKey([]byte("a"), res.ModRevision)}
	defer func() { _ = batch.Close() }()

	keys, values, err := eachKeys(t, s, batch, false)
	if err != nil || len(keys) != 1 || keys[0] != "a" || values[0] != "" {
		t.Fatalf("metadata visit = %q %q, %v; want [a] with no value and no error", keys, values, err)
	}
	if _, _, err := eachKeys(t, s, batch, true); !errors.Is(err, errEachFault) {
		t.Fatalf("value visit = %v, want the value read's fault", err)
	}
}

// TestEachLiveInBatch_ReadFaultStopsTheScan: a key whose metadata cannot be
// read is an error, not an absent key, and no key after it is visited.
func TestEachLiveInBatch_ReadFaultStopsTheScan(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"a", "b", "c"} {
		if _, err := s.Put([]byte(k), []byte("v"), 0); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	batch := &eachFaultBatch{Batch: s.Storage().Batch(), failGet: EncodeMetaKey([]byte("b"))}
	defer func() { _ = batch.Close() }()

	keys, _, err := eachKeys(t, s, batch, false)
	if !errors.Is(err, errEachFault) {
		t.Fatalf("EachLiveInBatch = %v, want the read fault", err)
	}
	if len(keys) != 1 || keys[0] != "a" {
		t.Fatalf("visited %q before the fault, want [a]", keys)
	}
}

// TestEachLiveInBatch_ScanFaultIsAStoreError: a fault of the metadata scan is
// the range scan's StoreError, never an empty, successful answer.
func TestEachLiveInBatch_ScanFaultIsAStoreError(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Put([]byte("a"), []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	batch := &eachFaultBatch{Batch: s.Storage().Batch(), failMeta: true}
	defer func() { _ = batch.Close() }()

	keys, _, err := eachKeys(t, s, batch, false)
	var se *StoreError
	if !errors.As(err, &se) || se.Op != "range scan" {
		t.Fatalf("EachLiveInBatch = %T (%v), want a range scan StoreError", err, err)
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
