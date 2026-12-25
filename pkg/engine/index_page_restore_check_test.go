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
	"context"
	"errors"
	"sync/atomic"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestIndexPage_MVCCRestoredIndexWithStrayEntryRefused: a fresh MVCC engine
// refuses a page of a restored index holding an entry no record gives it --
// as a legacy drop leaves one under a key its pending writes put back --
// rather than page it as the overlapping index's own: the restore check
// reads membership as well as completeness (#2625, Codex P1
// kv_engine.go:2492). An index with no stray entry still pages.
func TestIndexPage_MVCCRestoredIndexWithStrayEntryRefused(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	first, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	entry := uint64(0)
	apply := func(what string, e sm.Entry) {
		t.Helper()
		entry++
		e.Index = entry
		if err := first.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	apply("create txt", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts("txt", "name", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
	apply("create other", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts("other", "name", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
	apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"name":"carol"}`), 0))
	_ = first.Close(context.Background())

	// The entry of doc-1 in txt, copied under doc-9, which has no record.
	strayEntry(t, stg, []byte("idx:txt:"), []byte("doc-1"), []byte("doc-9"))

	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "txt", Limit: 10})
	var ue *index.PageUnsupportedError
	if !errors.As(err, &ue) || ue.IndexName != "txt" {
		t.Fatalf("page txt = %+v, err = %v; want *index.PageUnsupportedError naming txt", got, err)
	}
	got, err = eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "other", Limit: 10})
	if err != nil || len(got.(*index.Page).Entries) != 1 {
		t.Fatalf("page other = %+v, err = %v; want doc-1", got, err)
	}
}

// strayEntry writes, beside the index entry under prefix that names
// record, a copy naming stray instead (both keys of one length).
func strayEntry(t *testing.T, stg storage.Storage, prefix, record, stray []byte) {
	t.Helper()
	iter := stg.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: append(bytes.Clone(prefix), 0xff)})
	var key, value []byte
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if bytes.Contains(iter.Key(), record) {
			key, value = bytes.Clone(iter.Key()), bytes.Clone(iter.Value())
			break
		}
	}
	_ = iter.Close()
	if key == nil {
		t.Fatalf("no entry under %q names %q", prefix, record)
	}
	if err := stg.Set(bytes.Replace(key, record, stray, 1), value); err != nil {
		t.Fatalf("put stray entry: %v", err)
	}
}

// unboundedStorage hides that the storage it wraps reads lazily
// (storage.IteratesBounded is false), and counts the iterators opened
// without bounds: a walk of the whole store.
type unboundedStorage struct {
	storage.Storage
	whole atomic.Int64
}

func (u *unboundedStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	if opts == nil || (opts.LowerBound == nil && opts.UpperBound == nil) {
		u.whole.Add(1)
	}
	return u.Storage.NewIterator(opts)
}

// TestIndexPage_KVRestoreCheckSkipsUnboundedStorage: a KV engine opening
// over a storage that cannot read a bounded range answers no page of it, so
// its restore check reads nothing -- before, it copied every key and value
// of the store into memory (#2625, Codex P1 kv_engine.go:2319). Its pages
// are refused.
func TestIndexPage_KVRestoreCheckSkipsUnboundedStorage(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	h := &kvDropHarness{t: t, eng: NewKVEngine(stg)}
	h.put("doc-1", `{"n":"x"}`)
	h.create("a", "n", true)

	wrapped := &unboundedStorage{Storage: stg}
	eng := NewKVEngine(wrapped)
	if n := wrapped.whole.Load(); n != 0 {
		t.Fatalf("opening walked the whole store %d times; want none", n)
	}
	_, err := (&kvDropHarness{t: t, eng: eng}).pageKeys("a")
	var ue *index.PageUnsupportedError
	if !errors.As(err, &ue) {
		t.Fatalf("page a over unbounded storage: err = %v; want *index.PageUnsupportedError", err)
	}
}
