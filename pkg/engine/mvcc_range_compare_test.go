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

package engine

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// iterCountingBatch counts what a read does through the batch: the iterators
// it opens, and the metadata records and values it gets.
type iterCountingBatch struct {
	storage.Batch
	iters    int
	metaGets int
	dataGets int
}

func (b *iterCountingBatch) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	b.iters++
	return b.Batch.NewIterator(opts)
}

// Get counts the reads of a key's live metadata record and of its value.
func (b *iterCountingBatch) Get(key []byte) ([]byte, error) {
	if bytes.HasPrefix(key, mvcc.MetaLowerBound()) {
		b.metaGets++
	} else {
		b.dataGets++
	}
	return b.Batch.Get(key)
}

// TestEvaluateTxnCompare_RangeStopsAtFirstMismatch: a range compare over many
// keys is decided key by key. The first key that fails decides it, and no
// later key is read; a compare every key satisfies reads each key once.
func TestEvaluateTxnCompare_RangeStopsAtFirstMismatch(t *testing.T) {
	const n = 500
	stg := memory.NewStorage()
	store, err := mvcc.New(stg)
	if err != nil {
		t.Fatalf("mvcc.New: %v", err)
	}
	for i := range n {
		if _, err := store.Put(fmt.Appendf(nil, "k%04d", i), []byte("value"), 0); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	compare := func(target service.CompareTarget, result service.CompareResult, rev int64, value []byte) protocol.DecodedCompare {
		return protocol.DecodedCompare{
			Key: []byte("k"), RangeEnd: []byte("l"), Target: byte(target), Result: byte(result),
			ModRevision: rev, Value: value,
		}
	}

	cases := []struct {
		name         string
		dc           protocol.DecodedCompare
		holds        bool
		wantMetaGets int
		wantDataGets int
	}{
		// Every key's mod revision is at least 1: the first key fails, and
		// a metadata compare never reads a value.
		{"mod < 1 fails at the first key", compare(service.CompareModRevision, service.CompareLess, 1, nil), false, 1, 0},
		{"value != value fails at the first key", compare(service.CompareValue, service.CompareNotEqual, 0, []byte("value")), false, 1, 1},
		{"mod > 0 holds for every key", compare(service.CompareModRevision, service.CompareGreater, 0, nil), true, n, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			batch := &iterCountingBatch{Batch: stg.Batch()}
			defer func() { _ = batch.Close() }()
			holds, err := evaluateTxnCompare(store, batch, tc.dc)
			if err != nil {
				t.Fatalf("evaluateTxnCompare: %v", err)
			}
			if holds != tc.holds {
				t.Fatalf("holds = %v, want %v", holds, tc.holds)
			}
			if batch.iters != 1 || batch.metaGets != tc.wantMetaGets || batch.dataGets != tc.wantDataGets {
				t.Fatalf("read %d iterators, %d metadata records and %d values; want 1, %d and %d",
					batch.iters, batch.metaGets, batch.dataGets, tc.wantMetaGets, tc.wantDataGets)
			}
		})
	}
}

// TestEachLiveInBatch_MetadataOnly: a visit without values sees each key's
// version and revisions and no value, and the visit that returns false ends
// the scan.
func TestEachLiveInBatch_MetadataOnly(t *testing.T) {
	stg := memory.NewStorage()
	store, err := mvcc.New(stg)
	if err != nil {
		t.Fatalf("mvcc.New: %v", err)
	}
	for _, k := range []string{"a", "b", "c"} {
		if _, err := store.Put([]byte(k), []byte("value"), 0); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	batch := stg.Batch()
	defer func() { _ = batch.Close() }()
	var seen []string
	err = store.EachLiveInBatch(batch, []byte("a"), []byte("z"), false, func(kv *service.KeyValue) bool {
		if kv.Value != nil || kv.Version != 1 || kv.ModRevision == 0 {
			t.Fatalf("key %q: value %q version %d mod %d, want metadata alone", kv.Key, kv.Value, kv.Version, kv.ModRevision)
		}
		seen = append(seen, string(kv.Key))
		return len(seen) < 2
	})
	if err != nil {
		t.Fatalf("EachLiveInBatch: %v", err)
	}
	if len(seen) != 2 || seen[0] != "a" || seen[1] != "b" {
		t.Fatalf("visited %q, want [a b]", seen)
	}
}
