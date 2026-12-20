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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// keyOrderStoreValues are text values the raw encoding confuses: "a:b"
// shares its entry prefix with "a".
var keyOrderStoreValues = []string{"a", "a1", "a/x", "a:b"}

func keyOrderCreate(entry uint64, field string, opts protocol.IndexCreateOptions) sm.Entry {
	return sm.Entry{Index: entry, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_n", field, opts))}
}

func keyOrderPut(t *testing.T, entry uint64, i int, v string) sm.Entry {
	t.Helper()
	body, err := json.Marshal(map[string]string{"n": v})
	if err != nil {
		t.Fatalf("marshal %q: %v", v, err)
	}
	return sm.Entry{Index: entry, Cmd: mustEncode(kv.EncodePut([]byte(fmt.Sprintf("doc/%d", i)), body))}
}

// keyOrderPuts returns a put of every keyOrderStoreValues record, from entry.
func keyOrderPuts(t *testing.T, entry uint64) []sm.Entry {
	t.Helper()
	puts := make([]sm.Entry, 0, len(keyOrderStoreValues))
	for i, v := range keyOrderStoreValues {
		puts = append(puts, keyOrderPut(t, entry+uint64(i), i, v))
	}
	return puts
}

// storeAnswers is what by_n answers for the whole range and for each value
// alone.
func storeAnswers(t *testing.T, s *PebbleStateMachine) map[string]map[string][]string {
	t.Helper()
	ranges := [][2][]byte{{nil, nil}}
	for _, v := range keyOrderStoreValues {
		ranges = append(ranges, [2][]byte{[]byte(v), []byte(v + "\x00")})
	}
	out := make(map[string]map[string][]string, len(ranges))
	for _, r := range ranges {
		got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n", Start: r[0], End: r[1]})
		if err != nil {
			t.Fatalf("index scan [%q, %q): %v", r[0], r[1], err)
		}
		answer := make(map[string][]string)
		for term, keys := range got.(map[string][][]byte) {
			for _, k := range keys {
				answer[term] = append(answer[term], string(k))
			}
			slices.Sort(answer[term])
		}
		out[fmt.Sprintf("[%q, %q)", r[0], r[1])] = answer
	}
	return out
}

// wantStoreAnswersFullScan fails unless by_n answers what a scan of the
// keyOrderStoreValues records answers.
func wantStoreAnswersFullScan(t *testing.T, s *PebbleStateMachine, when string) {
	t.Helper()
	want := make(map[string]map[string][]string)
	ranges := [][2]string{{"", ""}}
	for _, v := range keyOrderStoreValues {
		ranges = append(ranges, [2]string{v, v + "\x00"})
	}
	for _, r := range ranges {
		answer := make(map[string][]string)
		for i, v := range keyOrderStoreValues {
			if (r[0] == "" || v >= r[0]) && (r[1] == "" || v < r[1]) {
				answer[v] = append(answer[v], fmt.Sprintf("doc/%d", i))
			}
		}
		var start, end []byte
		if r[0] != "" {
			start, end = []byte(r[0]), []byte(r[1])
		}
		want[fmt.Sprintf("[%q, %q)", start, end)] = answer
	}
	got := storeAnswers(t, s)
	if !maps.EqualFunc(got, want, func(a, b map[string][]string) bool {
		return maps.EqualFunc(a, b, slices.Equal[[]string])
	}) {
		t.Errorf("%s: index answers %q, a scan of the records answers %q", when, got, want)
	}
}

func servedTextEncoding(t *testing.T, s *PebbleStateMachine) int {
	t.Helper()
	idx, ok := s.indexes["by_n"]
	if !ok {
		t.Fatal("by_n is not served")
	}
	return index.TextEncodingOf(idx)
}

// TestPebbleStateMachine_KeyOrderIndexSurvivesReopen: a value-ordered index
// is restored by a reopened store at the encoding its entries were written
// in, and a dropped one is not restored (go-qrdb#2601).
func TestPebbleStateMachine_KeyOrderIndexSurvivesReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	open := func() *PebbleStateMachine {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	closeStore := func(s *PebbleStateMachine) {
		t.Helper()
		if err := s.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	s := open()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})))
	closeStore(s)

	s = open()
	if enc := servedTextEncoding(t, s); enc != index.TextEncodingVersion {
		t.Fatalf("restored text encoding = %d, want %d", enc, index.TextEncodingVersion)
	}
	wantStoreAnswersFullScan(t, s, "after reopen")
	drop := mustEncode(protocol.EncodeIndexDropOpts("by_n", protocol.IndexDropOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 11, Cmd: drop}})
	closeStore(s)

	s = open()
	defer closeStore(s)
	if _, ok := s.indexes["by_n"]; ok {
		t.Fatal("a dropped index was restored")
	}
}

// TestPebbleStateMachine_KeyOrderIndexSnapshotRecovery: a replica holding a
// raw-encoded instance of an index that installs a snapshot taken after the
// key-order rebuild serves the index at the snapshot's encoding
// (go-qrdb#2601).
func TestPebbleStateMachine_KeyOrderIndexSnapshotRecovery(t *testing.T) {
	leader := openExtendedStore(t)
	applyExtEntries(t, leader, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{})})
	applyExtEntries(t, leader, keyOrderPuts(t, 2))
	applyExtEntries(t, leader, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})})

	snapCtx, err := leader.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var snap bytes.Buffer
	if err := leader.SaveSnapshot(context.Background(), snapCtx, &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	follower := openExtendedStore(t)
	applyExtEntries(t, follower, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{})})
	if enc := servedTextEncoding(t, follower); enc != 0 {
		t.Fatalf("follower text encoding before recovery = %d, want 0", enc)
	}
	if err := follower.RecoverFromSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if enc := servedTextEncoding(t, follower); enc != index.TextEncodingVersion {
		t.Fatalf("follower text encoding after recovery = %d, want %d", enc, index.TextEncodingVersion)
	}
	wantStoreAnswersFullScan(t, follower, "after snapshot recovery")
}

// TestPebbleStateMachine_KeyOrderRebuildBatchGrouping: a key-order rebuild
// applied in the same Update as puts before it indexes them, as a replica
// applying the same entries in separate Updates does (go-qrdb#2601).
func TestPebbleStateMachine_KeyOrderRebuildBatchGrouping(t *testing.T) {
	entries := func(t *testing.T) []sm.Entry {
		return append(keyOrderPuts(t, 2), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}))
	}
	together := openExtendedStore(t)
	applyExtEntries(t, together, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{})})
	applyExtEntries(t, together, entries(t))

	apart := openExtendedStore(t)
	applyExtEntries(t, apart, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{})})
	for _, e := range entries(t) {
		applyExtEntries(t, apart, []sm.Entry{e})
	}

	wantStoreAnswersFullScan(t, together, "puts and rebuild in one Update")
	wantStoreAnswersFullScan(t, apart, "puts and rebuild in separate Updates")
	if a, b := storeAnswers(t, together), storeAnswers(t, apart); !maps.EqualFunc(a, b, func(x, y map[string][]string) bool {
		return maps.EqualFunc(x, y, slices.Equal[[]string])
	}) {
		t.Errorf("one Update answers %q, separate Updates answer %q", a, b)
	}
}

// TestPebbleStateMachine_KeyOrderRebuildKeepsDefinition: the encoding-only
// rebuild keeps the unique constraint and field of the index, and a delayed
// create without the flag leaves it ordered (go-qrdb#2601).
func TestPebbleStateMachine_KeyOrderRebuildKeepsDefinition(t *testing.T) {
	s := openExtendedStore(t)
	applyExtEntries(t, s, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{Unique: true})})
	applyExtEntries(t, s, keyOrderPuts(t, 2))
	applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "m", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})})
	applyExtEntries(t, s, []sm.Entry{keyOrderCreate(11, "m", protocol.IndexCreateOptions{})})

	if enc := servedTextEncoding(t, s); enc != index.TextEncodingVersion {
		t.Fatalf("text encoding = %d, want %d", enc, index.TextEncodingVersion)
	}
	cfg := s.indexConfigs["by_n"]
	if !cfg.Unique {
		t.Error("the rebuild dropped the unique constraint")
	}
	if field := s.indexFields["by_n"]; field != "n" {
		t.Errorf("field = %q, want the original n", field)
	}
	wantStoreAnswersFullScan(t, s, "after the rebuild and a delayed create")
}
