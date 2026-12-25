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
