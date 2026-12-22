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
	"strings"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestIndexPage_MVCCSurvivorOfOverlappingDropAfterRestart: the mark that
// refuses pages of an index a drop cleared in part is held in memory only,
// since the drop keeps the writes of the release before. A fresh engine
// opened over the storage -- a restart, or a snapshot recovery -- no longer
// knows the drop, so it refuses a page of every index it restores, with
// *index.PageUnsupportedError, rather than return the survivor's pages
// short; an index created again, or created after the engine opened, pages
// all its entries (#2625, Codex P1 mvcc_engine.go:3983).
func TestIndexPage_MVCCSurvivorOfOverlappingDropAfterRestart(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	first, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	entry := uint64(0)
	apply := func(eng *MVCCEngine, what string, e sm.Entry) {
		t.Helper()
		entry++
		e.Index = entry
		if err := eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	create := func(eng *MVCCEngine, name, field string) {
		t.Helper()
		apply(eng, "create "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts(name, field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
	}
	drop := func(eng *MVCCEngine, name string) {
		t.Helper()
		apply(eng, "drop "+name, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDropOpts(name, protocol.IndexDropOptions{Catalog: true}))})
	}
	page := func(eng *MVCCEngine, name string) ([]string, error) {
		got, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
		if err != nil {
			return nil, err
		}
		var keys []string
		for _, e := range got.(*index.Page).Entries {
			keys = append(keys, string(e.Key))
		}
		return keys, nil
	}
	refused := func(eng *MVCCEngine, when string) {
		t.Helper()
		got, err := page(eng, "a")
		var ue *index.PageUnsupportedError
		if !errors.As(err, &ue) || ue.IndexName != "a" || !strings.Contains(ue.Reason, "restored from storage") {
			t.Fatalf("page a %s = %q, err = %v; want *index.PageUnsupportedError naming the restore", when, got, err)
		}
	}
	rebuilt := func(eng *MVCCEngine, when string) {
		t.Helper()
		drop(eng, "a")
		create(eng, "a", "n")
		if got, err := page(eng, "a"); err != nil || !slices.Equal(got, []string{"doc-3", "doc-1"}) {
			t.Fatalf("page a created again %s = %q, err = %v; want [doc-3 doc-1]", when, got, err)
		}
	}

	create(first, "a", "n")
	create(first, "a:b", "m")
	apply(first, "put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"x"}`), 0))
	apply(first, "put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"m":"y"}`), 0))
	// The entry of a for "b:z" lies in the key range of a:b.
	apply(first, "put doc-3", mvccPutEntry(0, []byte("doc-3"), []byte(`{"n":"b:z"}`), 0))
	drop(first, "a:b")
	t.Cleanup(func() { _ = first.Close(context.Background()) })

	// A snapshot recovery opens a fresh engine over a copy of the storage.
	recovered := memory.NewStorage()
	t.Cleanup(func() { _ = recovered.Close() })
	copyStorage(t, stg, recovered)
	// An online restore imports a copy beneath a running engine.
	imported := memory.NewStorage()
	t.Cleanup(func() { _ = imported.Close() })
	copyStorage(t, stg, imported)

	reopened, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	refused(reopened, "after a restart")
	// A create of the same definition changes nothing and lifts nothing.
	create(reopened, "a", "n")
	refused(reopened, "after a create of the same definition")
	// An index created after the engine opened is built from the records.
	create(reopened, "c", "m")
	if got, err := page(reopened, "c"); err != nil || !slices.Equal(got, []string{"doc-2"}) {
		t.Fatalf("page c created after the restart = %q, err = %v; want [doc-2]", got, err)
	}
	rebuilt(reopened, "after a restart")

	fromSnapshot, err := NewMVCCEngine(recovered)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	t.Cleanup(func() { _ = fromSnapshot.Close(context.Background()) })
	refused(fromSnapshot, "after a snapshot recovery")
	rebuilt(fromSnapshot, "after a snapshot recovery")

	// A running engine whose storage an online restore imported into
	// reloads its indexes with the same completeness check, so it refuses
	// as a restart would (ReloadIndexes, #1777).
	liveStg := memory.NewStorage()
	t.Cleanup(func() { _ = liveStg.Close() })
	live, err := NewMVCCEngine(liveStg)
	if err != nil {
		t.Fatalf("NewMVCCEngine (live): %v", err)
	}
	t.Cleanup(func() { _ = live.Close(context.Background()) })
	copyStorage(t, imported, liveStg)
	if err := live.ReloadRevision(); err != nil {
		t.Fatalf("ReloadRevision: %v", err)
	}
	if err := live.ReloadIndexes(); err != nil {
		t.Fatalf("ReloadIndexes: %v", err)
	}
	refused(live, "after an online import")
	rebuilt(live, "after an online import")
}

// copyStorage copies every key of src into dst.
func copyStorage(t *testing.T, src, dst storage.Storage) {
	t.Helper()
	it := src.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	batch := dst.Batch()
	defer func() { _ = batch.Close() }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := batch.Set(slices.Clone(it.Key()), slices.Clone(it.Value())); err != nil {
			t.Fatalf("copy %q: %v", it.Key(), err)
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("commit copy: %v", err)
	}
}
