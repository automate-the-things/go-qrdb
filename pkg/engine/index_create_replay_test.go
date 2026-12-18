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
	"context"
	"fmt"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// replayCreate is a create of by_n over field with opts.
func replayCreate(entry uint64, field string, opts protocol.IndexCreateOptions) sm.Entry {
	return sm.Entry{Index: entry, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_n", field, opts))}
}

// replayIndexState is replayIndexStateOf by_n.
func replayIndexState(eng valueTypeEngine) string { return replayIndexStateOf(eng, "by_n") }

// replayIndexStateOf is the definition, field and text encoding eng serves
// the index name with, and what it answers for a set of scans.
func replayIndexStateOf(eng valueTypeEngine, name string) string {
	var (
		idx   index.Index
		field string
		ok    bool
	)
	switch e := eng.(type) {
	case *KVEngine:
		idx, ok = e.indexes[name]
		field = e.indexFields[name]
	case *MVCCEngine:
		e.indexMu.RLock()
		idx, ok = e.indexes[name]
		field = e.indexFields[name]
		e.indexMu.RUnlock()
	}
	if !ok {
		return name + " absent"
	}
	var cfg any = "no definition"
	if def, isDef := idx.(interface{ Config() index.IndexConfig }); isDef {
		cfg = fmt.Sprintf("%+v", def.Config())
	}
	out := fmt.Sprintf("def={%v} field=%s encoding=%d", cfg, field, index.TextEncodingOf(idx))
	for _, r := range [][2]string{{"", ""}, {"a", "a\x00"}, {"a1", "a1\x00"}, {"a:b", "a:b\x00"}, {"a@example.com", "a@example.com\x00"}, {"0", "9"}} {
		var start, end []byte
		if r[0] != "" {
			start, end = []byte(r[0]), []byte(r[1])
		}
		got, err := eng.Lookup(context.Background(), index.IndexScanRequest{IndexName: name, Start: start, End: end})
		out += fmt.Sprintf(" [%q, %q) %v %v", r[0], r[1], got, err)
	}
	return out
}

// replayEngine applies steps to eng, each step in one Update, and returns
// the results, error and by_n state after each.
func replayEngine(eng valueTypeEngine, steps [][]sm.Entry) []string {
	out := make([]string, 0, len(steps))
	for _, step := range steps {
		results := make([]sm.Result, len(step))
		err := eng.Update(context.Background(), step, results)
		out = append(out, fmt.Sprintf("results=%+v err=%v %s", results, err, replayIndexState(eng)))
	}
	return out
}

// TestIndexCreateReplay_MergeBase replays one log of creates without
// KeyOrderRecord, re-creates, rescopes and puts through the merge base's
// create handler (8f4a5da2665f, kept as mergeBaseHandleIndexCreate and
// mergeBaseMVCCHandleIndexCreate) and through the current one on KVEngine
// and MVCCEngine, a command per Update and the whole log in one Update, and
// fails unless both leave the same results, write refusals, definitions and
// answers after every step, and an MVCCEngine reopened on each restores the
// same index from its catalog record (go-qrdb#2639). The log holds the
// cases the earlier-form rules turn on: a key-order re-create over a raw
// unique index keeps its field and uniqueness, a text re-create of the
// same owner is a no-op on an ordered index, and key order without the
// catalog is suppressed on MVCCEngine.
func TestIndexCreateReplay_MergeBase(t *testing.T) {
	doc := func(n, m string) string { return fmt.Sprintf(`{"n":%q,"m":%q}`, n, m) }
	ordered := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}
	logFor := func(put func(idx uint64, key, value string) sm.Entry) [][]sm.Entry {
		return [][]sm.Entry{
			{put(1, "doc/0", doc("a", "z0")), put(2, "doc/1", doc("a1", "z1")), put(3, "doc/2", doc("a/x", "z2")), put(4, "doc/3", doc("a:b", "z3"))},
			// A raw unique index and a put it refuses.
			{replayCreate(10, "n", protocol.IndexCreateOptions{Unique: true, Catalog: true})},
			{put(11, "doc/9", doc("a", "z9"))},
			// A key-order re-create over another field keeps the raw
			// index's field and uniqueness.
			{replayCreate(12, "m", ordered)},
			{put(13, "doc/8", doc("a", "z8"))},
			// The same owner's text re-create is a no-op on the ordered
			// index; key order without the catalog.
			{replayCreate(14, "n", protocol.IndexCreateOptions{Catalog: true})},
			{replayCreate(15, "n", protocol.IndexCreateOptions{KeyOrder: true})},
			{replayCreate(16, "n", protocol.IndexCreateOptions{})},
			// A unique rescope, and a put it refuses.
			{replayCreate(17, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, Rescope: true, Unique: true, KeyPrefix: "doc/0"})},
			{put(18, "doc/00", doc("a", "z00"))},
			{put(19, "doc/7", doc("a", "z7"))},
			// A numeric re-create and back to text.
			{replayCreate(20, "n", protocol.IndexCreateOptions{Numeric: true, Catalog: true})},
			{replayCreate(21, "n", ordered)},
			{replayCreate(22, "n", protocol.IndexCreateOptions{Catalog: true})},
			// A fresh index created with key order but not the catalog.
			{sm.Entry{Index: 23, Cmd: mustEncode(protocol.EncodeIndexDrop("by_n"))}},
			{replayCreate(24, "n", protocol.IndexCreateOptions{KeyOrder: true})},
			{replayCreate(25, "n", ordered)},
		}
	}

	newStorage := func() storage.Storage {
		stg := memory.NewStorage()
		t.Cleanup(func() { _ = stg.Close() })
		return stg
	}
	openKV := func(mergeBase bool) valueTypeEngine {
		e := NewKVEngine(newStorage())
		if mergeBase {
			e.extHandlers[protocol.OpIndexCreate] = e.mergeBaseHandleIndexCreate
		}
		return e
	}
	openMVCC := func(stg storage.Storage, mergeBase bool) *MVCCEngine {
		e := openCatalogEngine(t, stg)
		if mergeBase {
			e.updateHandlers[protocol.OpIndexCreate] = e.mergeBaseMVCCHandleIndexCreate
		}
		return e
	}
	mvccPut := func(idx uint64, key, value string) sm.Entry {
		return mvccPutEntry(idx, []byte(key), []byte(value), 0)
	}

	compare := func(t *testing.T, got, want []string) {
		t.Helper()
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("step %d: current handler leaves\n%s\nmerge base leaves\n%s", i, got[i], want[i])
			}
		}
	}
	oneUpdate := func(log [][]sm.Entry) [][]sm.Entry {
		var all []sm.Entry
		for _, step := range log {
			all = append(all, step...)
		}
		return [][]sm.Entry{all}
	}

	t.Run("KVEngine", func(t *testing.T) {
		log := logFor(kvPutEntry)
		compare(t, replayEngine(openKV(false), log), replayEngine(openKV(true), log))
		compare(t, replayEngine(openKV(false), oneUpdate(log)), replayEngine(openKV(true), oneUpdate(log)))
	})

	t.Run("MVCCEngine", func(t *testing.T) {
		log := logFor(mvccPut)
		for name, steps := range map[string][][]sm.Entry{"a command per update": log, "the log in one update": oneUpdate(log)} {
			t.Run(name, func(t *testing.T) {
				baseStg, curStg := newStorage(), newStorage()
				base, cur := openMVCC(baseStg, true), openMVCC(curStg, false)
				compare(t, replayEngine(cur, steps), replayEngine(base, steps))
				got := replayIndexState(reopenCatalogEngine(t, cur, curStg))
				want := replayIndexState(reopenCatalogEngine(t, base, baseStg))
				if got != want {
					t.Fatalf("reopened, the current handler's store serves\n%s\nthe merge base's serves\n%s", got, want)
				}
			})
		}
	})
}
