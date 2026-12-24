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
	"path/filepath"
	"reflect"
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
			if !s.keyOrderRecordMarked("by_n") {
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

// TestPebbleStateMachine_RefusedStrictUpgradeLeavesIndex proves a strict
// revised unique create refused over a raw-text unique index has no side
// effect, in every batch grouping of the log: the index serves the entries,
// and holds the definition, it served with the same log less the refused
// create, and no catalog record or revised-form mark is left.
func TestPebbleStateMachine_RefusedStrictUpgradeLeavesIndex(t *testing.T) {
	legacy := keyOrderCreate(4, "n", protocol.IndexCreateOptions{Unique: true})
	strict := keyOrderCreate(5, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
	tail := func(refused bool, entries ...sm.Entry) []sm.Entry {
		if refused {
			return append(entries, strict)
		}
		return entries
	}
	for _, tc := range []struct {
		name    string
		updates func(t *testing.T, refused bool) [][]sm.Entry
	}{
		{name: "one update", updates: func(t *testing.T, refused bool) [][]sm.Entry {
			return [][]sm.Entry{tail(refused, append(duplicatePuts(t), legacy)...)}
		}},
		{name: "puts then creates", updates: func(t *testing.T, refused bool) [][]sm.Entry {
			return [][]sm.Entry{duplicatePuts(t), tail(refused, legacy)}
		}},
		{name: "puts with legacy then strict", updates: func(t *testing.T, refused bool) [][]sm.Entry {
			return [][]sm.Entry{append(duplicatePuts(t), legacy), tail(refused)}
		}},
		{name: "each alone", updates: func(t *testing.T, refused bool) [][]sm.Entry {
			return [][]sm.Entry{duplicatePuts(t), {legacy}, tail(refused)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			apply := func(refused bool) (*PebbleStateMachine, []sm.Result) {
				s := openExtendedStore(t)
				var last []sm.Result
				for _, u := range tc.updates(t, refused) {
					if len(u) > 0 {
						last = applyExtEntries(t, s, u)
					}
				}
				return s, last
			}
			base, _ := apply(false)
			s, last := apply(true)
			got := last[len(last)-1]
			if wantRefusal := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, wantRefusal) {
				t.Fatalf("strict create result = %+v, want the conflict refusal %q", got, wantRefusal)
			}
			if record := catalogRecord(t, s); record != nil {
				t.Fatalf("the refused create recorded a catalog definition %q", record)
			}
			if s.keyOrderRecordMarked("by_n") {
				t.Fatal("the refused create marked the index as built by the revised form")
			}
			if cfg, want := s.indexConfigs["by_n"], base.indexConfigs["by_n"]; !reflect.DeepEqual(cfg, want) {
				t.Fatalf("index definition after the refusal = %+v, want the one before it %+v", cfg, want)
			}
			if keys, want := uniqueStrictKeys(t, s), uniqueStrictKeys(t, base); !slices.Equal(keys, want) {
				t.Fatalf("indexed keys after the refusal = %v, want the ones before it %v", keys, want)
			}
		})
	}
}

// TestPebbleStateMachine_StrictCreateOverNonStrictBuildAfterReopen proves the
// first strict create over a unique index a revised create without
// UniqueStrict built -- whose backfill skipped a duplicate -- does not adopt
// that incomplete index once the store is reopened: it reads the records and
// refuses on the duplicate, leaving the index, its catalog record and its
// marks as they were; with the duplicate gone it rebuilds the index with
// every record and records it strict, and the mark survives a reopen.
func TestPebbleStateMachine_StrictCreateOverNonStrictBuildAfterReopen(t *testing.T) {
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
	lenient := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	strict := func(entry uint64) sm.Entry {
		return keyOrderCreate(entry, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
	}

	s := open()
	applyExtEntries(t, s, append(duplicatePuts(t), lenient))
	closeStore(s)

	s = open()
	before := catalogRecord(t, s)
	if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, []string{"doc/0", "doc/1"}) {
		t.Fatalf("indexed keys of the lenient build = %v, want the later duplicate skipped", keys)
	}
	if s.uniqueStrictMarked("by_n") {
		t.Fatal("the restored lenient build is marked strict")
	}
	got := applyExtEntries(t, s, []sm.Entry{strict(11)})[0]
	if want := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, want) {
		t.Fatalf("strict create over the lenient build = %+v, want the conflict refusal %q", got, want)
	}
	if record := catalogRecord(t, s); !bytes.Equal(record, before) {
		t.Fatalf("the refused create changed the catalog record from %q to %q", before, record)
	}
	if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, []string{"doc/0", "doc/1"}) {
		t.Fatalf("indexed keys after the refusal = %v, want the ones before it", keys)
	}
	if s.uniqueStrictMarked("by_n") || !s.keyOrderRecordMarked("by_n") {
		t.Fatalf("marks after the refusal: strict %v, revised %v; want false, true", s.uniqueStrictMarked("by_n"), s.keyOrderRecordMarked("by_n"))
	}

	applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 12, 2, "c")})
	if got := applyExtEntries(t, s, []sm.Entry{strict(13)})[0]; got.Value != 1 || len(got.Data) != 0 {
		t.Fatalf("strict create without a duplicate = %+v, want success", got)
	}
	want := []string{"doc/0", "doc/1", "doc/2"}
	if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, want) {
		t.Fatalf("indexed keys after the strict rebuild = %v, want %v", keys, want)
	}
	if !s.uniqueStrictMarked("by_n") {
		t.Fatal("the strict rebuild did not mark the index strict")
	}
	closeStore(s)

	s = open()
	defer closeStore(s)
	if !s.uniqueStrictMarked("by_n") {
		t.Fatal("the reopened store lost the strict mark the rebuild recorded")
	}
	if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, want) {
		t.Fatalf("indexed keys after reopen = %v, want %v", keys, want)
	}
}

// TestPebbleStateMachine_StrictCreateWithoutUniqueChecksUniqueBuild proves
// the first strict create over a unique index a create without UniqueStrict
// built decides from the retained definition, not the command's Unique: a
// strict re-create asking for no uniqueness -- the API default -- keeps the
// original's (indexdef.RebuildOptions), so it checks the records, refuses
// on the duplicate the lenient build skipped and leaves the index and its
// catalog record as they were, and once the duplicate is gone rebuilds the
// index whole, recorded unique and strict, and marks it.
func TestPebbleStateMachine_StrictCreateWithoutUniqueChecksUniqueBuild(t *testing.T) {
	s := openExtendedStore(t)
	lenient := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	strict := func(entry uint64) sm.Entry {
		return keyOrderCreate(entry, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true})
	}
	applyExtEntries(t, s, append(duplicatePuts(t), lenient))
	before := catalogRecord(t, s)
	if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, []string{"doc/0", "doc/1"}) {
		t.Fatalf("indexed keys of the lenient build = %v, want the later duplicate skipped", keys)
	}

	got := applyExtEntries(t, s, []sm.Entry{strict(11)})[0]
	if want := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, want) {
		t.Fatalf("strict create without Unique over the lenient unique build = %+v, want the conflict refusal %q", got, want)
	}
	if record := catalogRecord(t, s); !bytes.Equal(record, before) {
		t.Fatalf("the refused create changed the catalog record from %q to %q", before, record)
	}
	if keys := uniqueStrictKeys(t, s); !slices.Equal(keys, []string{"doc/0", "doc/1"}) {
		t.Fatalf("indexed keys after the refusal = %v, want the ones before it", keys)
	}
	if s.uniqueStrictMarked("by_n") {
		t.Fatal("the refused create marked the index strict")
	}

	applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 12, 2, "c")})
	if got := applyExtEntries(t, s, []sm.Entry{strict(13)})[0]; got.Value != 1 || len(got.Data) != 0 {
		t.Fatalf("strict create without a duplicate = %+v, want success", got)
	}
	if keys, want := uniqueStrictKeys(t, s), []string{"doc/0", "doc/1", "doc/2"}; !slices.Equal(keys, want) {
		t.Fatalf("indexed keys after the strict rebuild = %v, want %v", keys, want)
	}
	if !s.uniqueStrictMarked("by_n") {
		t.Fatal("the strict rebuild did not mark the index strict")
	}
	_, _, opts, err := protocol.DecodeIndexCreateOpts(catalogRecord(t, s))
	if err != nil {
		t.Fatalf("decode catalog record: %v", err)
	}
	if !opts.Unique || !opts.UniqueStrict {
		t.Fatalf("catalog record after the strict rebuild = %+v, want unique and strict", opts)
	}
}
