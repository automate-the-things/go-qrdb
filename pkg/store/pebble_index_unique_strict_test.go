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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// uniqueStrictKeys returns the record keys by_n indexes, sorted.
func uniqueStrictKeys(t *testing.T, s *PebbleStateMachine) []string {
	t.Helper()
	got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"})
	if err != nil {
		t.Fatalf("index scan: %v", err)
	}
	var keys []string
	for _, ks := range got.(map[string][][]byte) {
		for _, k := range ks {
			keys = append(keys, string(k))
		}
	}
	slices.Sort(keys)
	return keys
}

// duplicatePuts stages records doc/0, doc/1 and doc/2 holding "a", "b" and
// "a", from entry 1.
func duplicatePuts(t *testing.T) []sm.Entry {
	return []sm.Entry{keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"), keyOrderPut(t, 3, 2, "a")}
}

// TestPebbleStateMachine_RevisedUniqueCreateWithoutStrictSkipsDuplicate proves
// a revised unique create without UniqueStrict -- the command a release
// before the flag proposes and applies -- applies that release's rules over
// records holding a value twice: it is not refused, its backfill skips the
// later record and the index commits with its catalog record, in either
// batch grouping and alike in both.
func TestPebbleStateMachine_RevisedUniqueCreateWithoutStrictSkipsDuplicate(t *testing.T) {
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	want := []string{"doc/0", "doc/1"}
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			s := openExtendedStore(t)
			var results []sm.Result
			if grouping == "separate" {
				applyExtEntries(t, s, duplicatePuts(t))
				results = applyExtEntries(t, s, []sm.Entry{create})
			} else {
				results = applyExtEntries(t, s, append(duplicatePuts(t), create))
			}
			got := results[len(results)-1]
			if bytes.Equal(got.Data, indexdef.UniqueConflict("by_n")) || got.Value != 1 {
				t.Fatalf("create result = %+v, want success without the strict flag", got)
			}
			if catalogRecord(t, s) == nil {
				t.Fatal("the create recorded no catalog definition")
			}
			if !s.indexKeyOrderRecord["by_n"] {
				t.Fatal("the create did not mark the index as built by the revised form")
			}
			if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, want) {
				t.Fatalf("indexed keys = %v, want %v (the later duplicate skipped)", keys, want)
			}
		})
	}
}

// TestPebbleStateMachine_RevisedUniqueBackfillViolationWithoutStrictSkipped
// proves a unique violation the backfill of a revised create without
// UniqueStrict meets is skipped, as the release before the flag skips it:
// the Update succeeds and the index commits without that entry.
func TestPebbleStateMachine_RevisedUniqueBackfillViolationWithoutStrictSkipped(t *testing.T) {
	s := openExtendedStore(t)
	applyExtEntries(t, s, keyOrderPuts(t, 1))
	orig := backfillPutHook
	backfillPutHook = func(key []byte) error {
		if string(key) == "doc/1" {
			return &index.UniqueViolationError{IndexName: "by_n", FieldValue: []byte("a1"), ExistingKey: []byte("doc/0"), NewKey: []byte("doc/1")}
		}
		return nil
	}
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	err := s.Update(context.Background(), []sm.Entry{create}, make([]sm.Result, 1))
	backfillPutHook = orig
	if err != nil {
		t.Fatalf("Update with a backfill unique violation and no strict flag: %v", err)
	}
	if catalogRecord(t, s) == nil {
		t.Fatal("the create recorded no catalog definition")
	}
	keys := uniqueStrictKeys(t, s)
	if slices.Contains(keys, "doc/1") || !slices.Contains(keys, "doc/0") {
		t.Fatalf("indexed keys = %v, want doc/1 skipped and the others indexed", keys)
	}
}

// TestPebbleStateMachine_RefusedStrictUpgradeAgreesAcrossGroupings proves a
// strict revised unique create refused over a raw-text unique index leaves
// the same index contents whatever batch grouping the log was applied in.
// The raw create reads committed storage, so in the Update that staged the
// records it misses them and in a later one it indexes one of them; the
// refusal rebuilds the raw index from the apply batch under its own
// definition, so every replica serves the entries a raw create over the
// committed records serves (docs/SPEC.md index-key-order).
func TestPebbleStateMachine_RefusedStrictUpgradeAgreesAcrossGroupings(t *testing.T) {
	legacy := keyOrderCreate(4, "n", protocol.IndexCreateOptions{Unique: true})
	strict := keyOrderCreate(5, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
	want := []string{"doc/0", "doc/1"}
	for _, tc := range []struct {
		name    string
		updates func(t *testing.T) [][]sm.Entry
	}{
		{name: "one update", updates: func(t *testing.T) [][]sm.Entry {
			return [][]sm.Entry{append(duplicatePuts(t), legacy, strict)}
		}},
		{name: "puts then creates", updates: func(t *testing.T) [][]sm.Entry {
			return [][]sm.Entry{duplicatePuts(t), {legacy, strict}}
		}},
		{name: "puts with legacy then strict", updates: func(t *testing.T) [][]sm.Entry {
			return [][]sm.Entry{append(duplicatePuts(t), legacy), {strict}}
		}},
		{name: "each alone", updates: func(t *testing.T) [][]sm.Entry {
			return [][]sm.Entry{duplicatePuts(t), {legacy}, {strict}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openExtendedStore(t)
			var last []sm.Result
			for _, u := range tc.updates(t) {
				last = applyExtEntries(t, s, u)
			}
			got := last[len(last)-1]
			if wantRefusal := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, wantRefusal) {
				t.Fatalf("strict create result = %+v, want the conflict refusal %q", got, wantRefusal)
			}
			if record := catalogRecord(t, s); record != nil {
				t.Fatalf("the refused create recorded a catalog definition %q", record)
			}
			if s.indexKeyOrderRecord["by_n"] {
				t.Fatal("the refused create marked the index as built by the revised form")
			}
			if cfg, ok := s.indexConfigs["by_n"]; !ok || !cfg.Unique {
				t.Fatalf("index definition after the refusal = %+v (held %v), want the unique raw one", cfg, ok)
			}
			if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, want) {
				t.Fatalf("indexed keys = %v, want %v in every grouping", keys, want)
			}
		})
	}
}
