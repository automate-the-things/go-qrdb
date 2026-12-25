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
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestIndexCreateReplay_MergeBaseNumeric replays a log of numeric index
// creates -- with and without KeyOrderRecord, which covers ordered text
// indexes only -- through the merge base's create handler
// (mergeBaseHandleIndexCreate) and through the current one, then reopens
// both stores and recovers both from a snapshot that holds no index. It
// fails unless both leave the same results, write refusals, catalog
// records, index answers and index lists after every step (go-qrdb#2639).
func TestIndexCreateReplay_MergeBaseNumeric(t *testing.T) {
	numeric := protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, Catalog: true}
	flagged := numeric
	flagged.KeyOrderRecord = true
	rescope := func(opts protocol.IndexCreateOptions, prefix string) protocol.IndexCreateOptions {
		opts.Rescope, opts.Unique, opts.KeyPrefix = true, true, prefix
		return opts
	}
	log := [][]sm.Entry{
		// A put and a numeric create of the record-flagged form in one
		// Update: the backfill reads the put the same Update staged.
		{replayPut(t, 1, "doc/0", "7"), keyOrderCreate(2, "n", flagged)},
		{replayPut(t, 3, "doc/1", "8")},
		// A unique rescope to one key range, and a put it refuses.
		{keyOrderCreate(4, "n", rescope(flagged, "doc/1"))},
		{replayPut(t, 5, "doc/10", "8")},
		// A re-create without the flag is a no-op.
		{keyOrderCreate(6, "n", numeric)},
		// Puts and a unique rescope to every key in one Update: the
		// duplicate the puts stage refuses the rescope.
		{replayPut(t, 7, "doc/2", "9"), replayPut(t, 8, "doc/3", "9"), keyOrderCreate(9, "n", rescope(flagged, "doc/"))},
		// A numeric create without key order but with the flag, over the
		// unique index, and one rebuilding it at another scope.
		{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Numeric: true, KeyOrderRecord: true})},
		{keyOrderCreate(11, "n", rescope(protocol.IndexCreateOptions{Numeric: true, KeyOrderRecord: true}, "doc/0"))},
		{replayPut(t, 12, "doc/01", "7")},
		{keyOrderCreate(13, "n", rescope(flagged, "doc/1"))},
		{replayPut(t, 14, "doc/11", "8")},
	}

	// snapshot is a store holding records but no index: recovering from it
	// withdraws only what the merge base withdraws.
	snapshot := openExtendedStore(t)
	applyExtEntries(t, snapshot, []sm.Entry{replayPut(t, 1, "doc/0", "7"), replayPut(t, 2, "doc/4", "8")})

	// run replays the log through one handler, a command per Update or the
	// whole log in one Update, reopens the store and recovers it from the
	// snapshot, and returns the state after every step.
	run := func(t *testing.T, mergeBase, oneUpdate bool) []string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "db")
		open := func() *PebbleStateMachine {
			t.Helper()
			s := NewPebbleStateMachine(nil)
			if _, err := s.Open(context.Background(), dir, nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			if mergeBase {
				s.updateHandlers[protocol.OpIndexCreate] = s.mergeBaseHandleIndexCreate
			}
			return s
		}
		steps := log
		if oneUpdate {
			var all []sm.Entry
			for _, step := range log {
				all = append(all, step...)
			}
			steps = [][]sm.Entry{all}
		}
		s := open()
		out := replay(t, s, steps)
		if err := s.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		s = open()
		defer func() { _ = s.Close(context.Background()) }()
		out = append(out, "reopen: "+replayState(t, s, nil, nil))
		snapshotInto(t, snapshot, s)
		out = append(out, "recovered: "+replayState(t, s, nil, nil))
		return append(out, replay(t, s, [][]sm.Entry{
			{replayPut(t, 20, "doc/12", "8")},
			{replayPut(t, 21, "doc/13", "8")},
		})...)
	}

	for _, oneUpdate := range []bool{false, true} {
		name := "a command per update"
		if oneUpdate {
			name = "the log in one update"
		}
		t.Run(name, func(t *testing.T) {
			want := run(t, true, oneUpdate)
			got := run(t, false, oneUpdate)
			if len(got) != len(want) {
				t.Fatalf("current handler left %d states, merge base %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("step %d: current handler leaves\n%s\nmerge base leaves\n%s", i, got[i], want[i])
				}
			}
		})
	}
}
