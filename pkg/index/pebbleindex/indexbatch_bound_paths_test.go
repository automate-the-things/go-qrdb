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

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexbatch"
)

// foreignIndex is an index.Index that is not Pebble-backed.
type foreignIndex struct{ index.Index }

// bindTo binds idx to b and fails the test when the binder refuses.
func bindTo(t *testing.T, idx *Index, b *pebble.Batch) index.Index {
	t.Helper()
	bound, ok := indexbatch.Bind(idx, b)
	if !ok || bound == nil {
		t.Fatalf("Bind(*pebble.Batch) = %v, %v; want an index, true", bound, ok)
	}
	return bound
}

// wantKeys fails the test unless idx answers value with exactly n keys.
func wantKeys(t *testing.T, idx index.Index, value string, n int, when string) {
	t.Helper()
	keys, err := idx.Get([]byte(value))
	if err != nil || len(keys) != n {
		t.Fatalf("%s: Get(%q) = %d keys, %v; want %d, nil", when, value, len(keys), err, n)
	}
}

// TestIndexBatchBind_RefusesForeignIndex: the registered binder binds only a
// Pebble-backed index; any other index.Index is refused.
func TestIndexBatchBind_RefusesForeignIndex(t *testing.T) {
	_, db := newPebbleIdx(t, "by_name", false)
	b := db.NewIndexedBatch()
	defer func() { _ = b.Close() }()
	if got, ok := indexbatch.Bind(&foreignIndex{}, b); ok || got != nil {
		t.Errorf("Bind(foreign index) = %v, %v; want nil, false", got, ok)
	}
}

// TestIndexBatchBind_ReadsAndDeletesThroughBatch: a bound index reads the
// batch it is bound to, so it sees its own staged entries before the commit,
// and stages its deletions there; the store sees neither until the commit.
func TestIndexBatchBind_ReadsAndDeletesThroughBatch(t *testing.T) {
	idx, db := newPebbleIdx(t, "by_name", false)
	if err := idx.Put([]byte("1"), []byte("alice")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	b := db.NewIndexedBatch()
	defer func() { _ = b.Close() }()
	bound := bindTo(t, idx, b)
	if err := bound.Put([]byte("2"), []byte("alice")); err != nil {
		t.Fatalf("bound Put: %v", err)
	}
	wantKeys(t, bound, "alice", 2, "bound, after the staged put")
	wantKeys(t, idx, "alice", 1, "store, before the commit")

	if err := bound.Delete([]byte("1"), []byte("alice")); err != nil {
		t.Fatalf("bound Delete: %v", err)
	}
	wantKeys(t, bound, "alice", 1, "bound, after the staged delete")
	wantKeys(t, idx, "alice", 1, "store, before the commit")

	if err := b.Commit(pebble.Sync); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	keys, err := idx.Get([]byte("alice"))
	if err != nil || len(keys) != 1 || string(keys[0]) != "2" {
		t.Fatalf("store after the commit: Get(alice) = %q, %v; want [2], nil", keys, err)
	}
}

// TestIndexBatchBind_ClearStagesInBatch: Clear on a bound index stages the
// deletion of every entry in the batch; the store keeps them until the
// commit, and a batch closed uncommitted leaves them in place.
func TestIndexBatchBind_ClearStagesInBatch(t *testing.T) {
	idx, db := newPebbleIdx(t, "by_name", false)
	for _, kv := range [][2]string{{"1", "alice"}, {"2", "bob"}, {"3", "carol"}} {
		if err := idx.Put([]byte(kv[0]), []byte(kv[1])); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}

	abandoned := db.NewIndexedBatch()
	if err := bindTo(t, idx, abandoned).Clear(); err != nil {
		t.Fatalf("bound Clear: %v", err)
	}
	if err := abandoned.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if all, err := idx.GetAll(); err != nil || len(all) != 3 {
		t.Fatalf("store after an uncommitted Clear: GetAll = %d keys, %v; want 3, nil", len(all), err)
	}

	b := db.NewIndexedBatch()
	defer func() { _ = b.Close() }()
	bound := bindTo(t, idx, b)
	if err := bound.Clear(); err != nil {
		t.Fatalf("bound Clear: %v", err)
	}
	if all, err := bound.GetAll(); err != nil || len(all) != 0 {
		t.Fatalf("bound after Clear: GetAll = %d keys, %v; want 0, nil", len(all), err)
	}
	if all, err := idx.GetAll(); err != nil || len(all) != 3 {
		t.Fatalf("store before the commit: GetAll = %d keys, %v; want 3, nil", len(all), err)
	}
	if err := b.Commit(pebble.Sync); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if all, err := idx.GetAll(); err != nil || len(all) != 0 {
		t.Fatalf("store after the commit: GetAll = %d keys, %v; want 0, nil", len(all), err)
	}
}
