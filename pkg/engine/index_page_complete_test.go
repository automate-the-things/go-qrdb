// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"context"
	"errors"
	"slices"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestIndexPage_MVCCRestoredIntactIndexesPage: a fresh MVCC engine -- a
// restart, or a snapshot recovery -- refuses a page only of an index it
// restores without an entry one of its records gives it. A numeric and an
// ordered text index no overlapping index ever touched page every entry
// after the engine opens again (#2625, Codex P1 mvcc_engine.go:1117).
func TestIndexPage_MVCCRestoredIntactIndexesPage(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	first, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = first.Close(context.Background()) })
	entry := uint64(0)
	apply := func(what string, e sm.Entry) {
		t.Helper()
		entry++
		e.Index = entry
		if err := first.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	create := func(name, field string, opts protocol.IndexCreateOptions) {
		t.Helper()
		apply("create "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts(name, field, opts))})
	}
	create("num", "age", protocol.IndexCreateOptions{Numeric: true, Catalog: true})
	create("txt", "name", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
	apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"age":30,"name":"carol"}`), 0))
	apply("put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"age":7,"name":"alice"}`), 0))
	apply("put doc-3", mvccPutEntry(0, []byte("doc-3"), []byte(`{"age":12,"name":"bob"}`), 0))

	recovered := memory.NewStorage()
	t.Cleanup(func() { _ = recovered.Close() })
	copyStorage(t, stg, recovered)

	for _, tc := range []struct {
		when string
		stg  storage.Storage
	}{{"after a restart", stg}, {"after a snapshot recovery", recovered}} {
		eng, err := NewMVCCEngine(tc.stg)
		if err != nil {
			t.Fatalf("open %s: %v", tc.when, err)
		}
		t.Cleanup(func() { _ = eng.Close(context.Background()) })
		for name, want := range map[string][]string{
			"num": {"doc-2", "doc-3", "doc-1"},
			"txt": {"doc-2", "doc-3", "doc-1"},
		} {
			got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
			if err != nil {
				t.Fatalf("page %s %s: %v; want every entry", name, tc.when, err)
			}
			var keys []string
			for _, e := range got.(*index.Page).Entries {
				keys = append(keys, string(e.Key))
			}
			if !slices.Equal(keys, want) || got.(*index.Page).More {
				t.Fatalf("page %s %s = %q (more %v), want %q", name, tc.when, keys, got.(*index.Page).More, want)
			}
		}
	}
}

// TestIndexPage_KVSurvivorOfOverlappingCreateAndDrop: a KV create clears
// its own key range before it builds, so the create of a:b removes the
// entry index a holds for "b:z", and its backfill, matching nothing, puts
// nothing back; the drop of a:b deletes nothing. A page of a afterwards,
// and after the engine opens again, either returns every entry its records
// give it or is refused with *index.PageUnsupportedError, never a short page
// reported complete; a create of a again pages it whole (#2625, Codex P1
// kv_engine.go:2335).
func TestIndexPage_KVSurvivorOfOverlappingCreateAndDrop(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	h := &kvDropHarness{t: t, eng: NewKVEngine(stg)}
	h.put("doc-1", `{"n":"x"}`)
	// The entry of a for "b:z" lies in the key range of a:b.
	h.put("doc-3", `{"n":"b:z"}`)
	h.create("a", "n", true)
	want := []string{"doc-3", "doc-1"}
	if got, err := h.pageKeys("a"); err != nil || !slices.Equal(got, want) {
		t.Fatalf("page a = %q, err = %v; want %q", got, err, want)
	}
	h.create("a:b", "absent", true)
	h.apply("drop a:b", dropCmd("a:b"))

	whole := func(eng *KVEngine, when string) {
		t.Helper()
		got, err := (&kvDropHarness{t: t, eng: eng}).pageKeys("a")
		var ue *index.PageUnsupportedError
		if errors.As(err, &ue) && ue.IndexName == "a" {
			return
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("page a %s = %q, err = %v; want %q or *index.PageUnsupportedError", when, got, err, want)
		}
	}
	whole(h.eng, "after the overlapping create and drop")
	whole(NewKVEngine(stg), "after a restart")

	h.apply("drop a", dropCmd("a"))
	h.create("a", "n", true)
	if got, err := h.pageKeys("a"); err != nil || !slices.Equal(got, want) {
		t.Fatalf("page a created again = %q, err = %v; want %q", got, err, want)
	}
}
