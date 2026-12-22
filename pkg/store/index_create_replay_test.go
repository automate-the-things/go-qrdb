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

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// replayPut is a put of {"n": v} at key.
func replayPut(t *testing.T, entry uint64, key, v string) sm.Entry {
	t.Helper()
	body, err := json.Marshal(map[string]string{"n": v})
	if err != nil {
		t.Fatalf("marshal %q: %v", v, err)
	}
	return sm.Entry{Index: entry, Cmd: mustEncode(kv.EncodePut([]byte(key), body))}
}

// replayState is what a store answers after one step of a replay: the
// step's results and error, by_n's catalog record, its answers and the
// index list.
func replayState(t *testing.T, s *PebbleStateMachine, results []sm.Result, err error) string {
	t.Helper()
	list, lerr := s.Lookup(context.Background(), index.IndexListRequest{})
	if lerr != nil {
		t.Fatalf("index list: %v", lerr)
	}
	var answers []string
	if slices.Contains(list.([]string), "by_n") {
		for _, r := range [][2]string{{"", ""}, {"a", "a\x00"}, {"a1", "a1\x00"}, {"a:b", "a:b\x00"}, {"0", "9"}} {
			var start, end []byte
			if r[0] != "" {
				start, end = []byte(r[0]), []byte(r[1])
			}
			got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n", Start: start, End: end})
			answers = append(answers, fmt.Sprintf("[%q, %q) %v %v", r[0], r[1], got, err))
		}
	}
	return fmt.Sprintf("results=%+v err=%v record=%q answers=%v list=%v",
		results, err, catalogRecord(t, s), answers, list)
}

// replay applies steps to s, each step in one Update, and returns the state
// after each.
func replay(t *testing.T, s *PebbleStateMachine, steps [][]sm.Entry) []string {
	t.Helper()
	out := make([]string, 0, len(steps))
	for _, step := range steps {
		results := make([]sm.Result, len(step))
		err := s.Update(context.Background(), step, results)
		out = append(out, replayState(t, s, results, err))
	}
	return out
}

// TestIndexCreateReplay_MergeBase replays one log of creates without
// KeyOrderRecord, rescopes, re-creates and puts through the merge base's
// create handler (mergeBaseHandleIndexCreate, 8f4a5da2665f) and through
// the current one, a command per Update and the whole log in one Update,
// and fails unless both leave the same results, write refusals, catalog
// records, index answers and index lists after every step (go-qrdb#2639).
func TestIndexCreateReplay_MergeBase(t *testing.T) {
	ordered := protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}
	log := [][]sm.Entry{
		keyOrderPuts(t, 1),
		// An earlier-form ordered create.
		{keyOrderCreate(10, "n", ordered)},
		// The same owner's text re-create without key order is a no-op on
		// the ordered index.
		{keyOrderCreate(11, "n", protocol.IndexCreateOptions{Catalog: true})},
		{keyOrderCreate(12, "n", protocol.IndexCreateOptions{})},
		// A unique rescope of the ordered index, and a put it refuses.
		{keyOrderCreate(13, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, Rescope: true, Unique: true, KeyPrefix: "doc/0"})},
		{replayPut(t, 14, "doc/00", "a")},
		{replayPut(t, 15, "doc/1", "a")},
		// Re-creates of the unique index without key order, with it and
		// without the catalog.
		{keyOrderCreate(16, "n", protocol.IndexCreateOptions{Catalog: true})},
		{keyOrderCreate(17, "n", ordered)},
		{keyOrderCreate(18, "n", protocol.IndexCreateOptions{KeyOrder: true})},
		{replayPut(t, 19, "doc/01", "a")},
		// A numeric re-create and back to text.
		{keyOrderCreate(20, "n", protocol.IndexCreateOptions{Numeric: true, Catalog: true})},
		{keyOrderCreate(21, "n", ordered)},
		{keyOrderCreate(22, "n", protocol.IndexCreateOptions{Catalog: true})},
		// A rescope back to every record, without key order.
		{keyOrderCreate(23, "n", protocol.IndexCreateOptions{Catalog: true, Rescope: true})},
		{replayPut(t, 24, "doc/2", "a")},
		{keyOrderCreate(25, "n", ordered)},
	}

	open := func(mergeBase bool) *PebbleStateMachine {
		s := openExtendedStore(t)
		if mergeBase {
			s.updateHandlers[protocol.OpIndexCreate] = s.mergeBaseHandleIndexCreate
		}
		return s
	}

	t.Run("a command per update", func(t *testing.T) {
		want := replay(t, open(true), log)
		got := replay(t, open(false), log)
		for i := range log {
			if got[i] != want[i] {
				t.Fatalf("step %d: current handler leaves\n%s\nmerge base leaves\n%s", i, got[i], want[i])
			}
		}
	})

	t.Run("the log in one update", func(t *testing.T) {
		var all []sm.Entry
		for _, step := range log {
			all = append(all, step...)
		}
		want := replay(t, open(true), [][]sm.Entry{all})
		got := replay(t, open(false), [][]sm.Entry{all})
		if got[0] != want[0] {
			t.Fatalf("current handler leaves\n%s\nmerge base leaves\n%s", got[0], want[0])
		}
	})
}

// TestIndexCreateReplay_GroupingIndependent replays logs whose outcome a
// create's read source decides, through the merge-base create handler and
// the current one, applied a command per Update, as one Update, and split
// where an apply batch could split them. Each grouping leaves the state the
// merge base leaves under the same grouping (a member of either applies the
// log in whatever Updates its apply loop forms):
//   - a unique rescope of a key-order index without KeyOrderRecord, after a
//     put in the same Update that makes the proposed scope hold a duplicate,
//     checks committed storage, as the merge base does;
//   - an unflagged numeric replacement, a put of a new record and an
//     unflagged text replacement backfill the same index whether the first
//     replacement shares an Update with the last two or not;
//   - an unflagged rescope after the delete of an indexed record (and a put
//     of a new one) in the same Update reads committed storage, as the
//     merge base does, in place or staged alike.
func TestIndexCreateReplay_GroupingIndependent(t *testing.T) {
	logs := map[string][]sm.Entry{
		"pending duplicate before a legacy key-order rescope": {
			keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}),
			replayPut(t, 11, "doc/05", "dup"),
			replayPut(t, 12, "doc/06", "dup"),
			keyOrderCreate(13, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true, Rescope: true, Unique: true, KeyPrefix: "doc/0"}),
			replayPut(t, 14, "doc/07", "dup"),
		},
		"unflagged replacements around a put": {
			keyOrderCreate(10, "n", protocol.IndexCreateOptions{Catalog: true}),
			keyOrderCreate(11, "n", protocol.IndexCreateOptions{Numeric: true, Catalog: true}),
			replayPut(t, 12, "doc/9", "pending"),
			keyOrderCreate(13, "n", protocol.IndexCreateOptions{Catalog: true}),
		},
		"record delete before an unflagged rescope": {
			keyOrderCreate(10, "n", protocol.IndexCreateOptions{Catalog: true}),
			replayPut(t, 11, "doc/9", "kept"),
			{Index: 12, Cmd: mustEncode(kv.EncodeDelete([]byte("doc/1")))},
			keyOrderCreate(13, "n", protocol.IndexCreateOptions{Catalog: true, Rescope: true, KeyPrefix: "doc/"}),
		},
	}
	open := func(mergeBase bool) *PebbleStateMachine {
		s := openExtendedStore(t)
		if mergeBase {
			s.updateHandlers[protocol.OpIndexCreate] = s.mergeBaseHandleIndexCreate
		}
		return s
	}
	for name, log := range logs {
		t.Run(name, func(t *testing.T) {
			n := len(log)
			groupings := map[string][][]sm.Entry{
				"a command per update": nil,
				"one update":           {log},
				"last two together":    {log[:n-2], log[n-2:]},
				"third last alone":     {log[:n-3], log[n-3 : n-2], log[n-2:]},
				"first two alone":      {log[:1], log[1:2], log[2:]},
			}
			for _, e := range log {
				groupings["a command per update"] = append(groupings["a command per update"], []sm.Entry{e})
			}
			for g, steps := range groupings {
				steps = append([][]sm.Entry{keyOrderPuts(t, 1)}, steps...)
				want := replay(t, open(true), steps)
				got := replay(t, open(false), steps)
				if got[len(got)-1] != want[len(want)-1] {
					t.Fatalf("%s: current handler leaves\n%s\nmerge base leaves\n%s", g, got[len(got)-1], want[len(want)-1])
				}
			}
		})
	}
}

// TestIndexCreateReplay_UnflaggedRescopeAfterDeleteFollowsMergeBase
// applies the delete of an indexed record and an unflagged rescope of its
// index over the record's prefix in separate Updates and in one, through
// the merge-base create handler and the current one. The current handler
// leaves what the merge base leaves under each grouping. The merge base
// itself is grouping-dependent here: its unflagged create backfills from
// committed storage, where the record a pending delete removes is still
// visible, so in one Update it indexes the deleted record and in two it
// does not. A member of the merge base applies the log in whatever Updates
// its apply loop forms, so a current member matching both groupings at
// once would diverge from it under one of them; the grouping-independent
// form is the key-order create (TestPebbleStateMachine_ReplaceAfterStaged
// RecordDeleteIsGroupingIndependent), proposed once every member applies
// it (featuregate.IndexKeyOrder), and the only form a rescope is proposed
// in (service.IndexService.CreateIndex): the unflagged one is replayed, not
// proposed.
func TestIndexCreateReplay_UnflaggedRescopeAfterDeleteFollowsMergeBase(t *testing.T) {
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{Catalog: true})
	del := sm.Entry{Index: 11, Cmd: mustEncode(kv.EncodeDelete([]byte("doc/1")))}
	rescope := keyOrderCreate(12, "n", protocol.IndexCreateOptions{Catalog: true, Rescope: true, KeyPrefix: "doc/"})
	open := func(mergeBase bool) *PebbleStateMachine {
		s := openExtendedStore(t)
		if mergeBase {
			s.updateHandlers[protocol.OpIndexCreate] = s.mergeBaseHandleIndexCreate
		}
		return s
	}
	groupings := map[string][][]sm.Entry{
		"apart":    {keyOrderPuts(t, 1), {create}, {del}, {rescope}},
		"together": {keyOrderPuts(t, 1), {create}, {del, rescope}},
	}
	// The command results are compared within a grouping only: the last
	// Update of "together" carries two results and that of "apart" one.
	// Across groupings the index answers are compared directly.
	answers := map[string]map[string]map[string][]string{}
	a1 := map[string]bool{}
	for g, steps := range groupings {
		mb, cur := open(true), open(false)
		want := replay(t, mb, steps)
		got := replay(t, cur, steps)
		if got[len(got)-1] != want[len(want)-1] {
			t.Fatalf("%s: current handler leaves\n%s\nmerge base leaves\n%s", g, got[len(got)-1], want[len(want)-1])
		}
		mbAnswers, curAnswers := storeAnswers(t, mb), storeAnswers(t, cur)
		if !reflect.DeepEqual(curAnswers, mbAnswers) {
			t.Fatalf("%s: current handler answers %v; merge base answers %v", g, curAnswers, mbAnswers)
		}
		answers[g] = mbAnswers
		holds := map[string]bool{}
		for name, st := range map[string]*PebbleStateMachine{"merge base": mb, "current": cur} {
			got, err := st.Lookup(context.Background(), index.IndexQueryRequest{IndexName: "by_n", Value: []byte("a1")})
			if err != nil {
				t.Fatalf("%s: %s a1 lookup: %v", g, name, err)
			}
			holds[name] = slices.ContainsFunc(got.([][]byte), func(k []byte) bool { return string(k) == "doc/1" })
		}
		if holds["current"] != holds["merge base"] {
			t.Fatalf("%s: a1 lookup holds doc/1 = %v on the current handler, %v on the merge base", g, holds["current"], holds["merge base"])
		}
		a1[g] = holds["merge base"]
	}
	// The merge base indexes the deleted doc/1 under a1 when the delete and
	// the rescope share an Update, and not when they apply apart.
	for g, want := range map[string]bool{"apart": false, "together": true} {
		if a1[g] != want {
			t.Errorf("%s: a1 lookup holds doc/1 = %v; want %v", g, a1[g], want)
		}
	}
	if reflect.DeepEqual(answers["apart"], answers["together"]) {
		// Should the merge base ever agree under both groupings, the
		// current handler can be made grouping-independent here too.
		t.Errorf("the merge base answers the same under both groupings, so the unflagged rescope need no longer depend on the grouping: %v", answers["apart"])
	}
}
