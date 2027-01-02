// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
// records, index answers and index lists after every step, and unless the
// current handler leaves for the whole log in one Update what the merge
// base leaves for a command per Update (go-qrdb#2639, go-qrdb#1821).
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

	// run replays steps through one handler, reopens the store and recovers
	// it from the snapshot. It returns the state after every step, or with
	// whole only the state after the last, with the results of all steps.
	run := func(t *testing.T, mergeBase, whole bool, steps [][]sm.Entry) []string {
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
		s := open()
		var out []string
		if whole {
			out = []string{replayLog(t, s, steps)}
		} else {
			out = replay(t, s, steps)
		}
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

	var all []sm.Entry
	for _, step := range log {
		all = append(all, step...)
	}
	for _, tc := range []struct {
		name string
		// whole compares the state after the whole log only.
		whole               bool
		mergeBase, replayed [][]sm.Entry
	}{
		{name: "a command per update", mergeBase: perCommand(log), replayed: perCommand(log)},
		{name: "puts and create in one update", whole: true, mergeBase: perCommand(log), replayed: log},
		{name: "the log in one update", whole: true, mergeBase: perCommand(log), replayed: [][]sm.Entry{all}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := run(t, true, tc.whole, tc.mergeBase)
			got := run(t, false, tc.whole, tc.replayed)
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
