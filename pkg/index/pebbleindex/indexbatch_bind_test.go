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

package pebbleindex

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexbatch"
)

// fakeBatch is an indexbatch.Batch that is not a Pebble batch.
type fakeBatch struct{}

func (fakeBatch) Empty() bool { return true }
func (fakeBatch) Len() int    { return 0 }

// TestIndexBatchBind_RefusesNonPebbleBatch: the registered binder binds only
// a *pebble.Batch; any other batch, a nil one included, is refused.
func TestIndexBatchBind_RefusesNonPebbleBatch(t *testing.T) {
	idx, _ := newPebbleIdx(t, "by_name", false)
	if got, ok := indexbatch.Bind(idx, fakeBatch{}); ok || got != nil {
		t.Errorf("Bind(fake batch) = %v, %v; want nil, false", got, ok)
	}
	var nilBatch *pebble.Batch
	if got, ok := indexbatch.Bind(idx, nilBatch); ok || got != nil {
		t.Errorf("Bind(nil *pebble.Batch) = %v, %v; want nil, false", got, ok)
	}
}

// TestIndexBatchBind_StagesInPebbleBatch: an index bound to a Pebble batch
// stages its entries in the batch; the database sees them only on commit.
func TestIndexBatchBind_StagesInPebbleBatch(t *testing.T) {
	idx, db := newPebbleIdx(t, "by_name", false)
	b := db.NewIndexedBatch()
	defer func() { _ = b.Close() }()

	bound, ok := indexbatch.Bind(idx, b)
	if !ok || bound == nil {
		t.Fatalf("Bind(*pebble.Batch) = %v, %v; want an index, true", bound, ok)
	}
	if err := bound.Put([]byte("1"), []byte("alice")); err != nil {
		t.Fatalf("bound Put: %v", err)
	}
	if b.Empty() {
		t.Fatal("bound Put staged nothing in the batch")
	}
	if keys, err := idx.Get([]byte("alice")); err != nil || len(keys) != 0 {
		t.Fatalf("Get before commit = %d keys, %v; want 0, nil", len(keys), err)
	}
	if err := b.Commit(pebble.Sync); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if keys, err := idx.Get([]byte("alice")); err != nil || len(keys) != 1 {
		t.Fatalf("Get after commit = %d keys, %v; want 1, nil", len(keys), err)
	}
}
