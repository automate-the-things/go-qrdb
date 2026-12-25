// Copyright 2025 Jeremy Hahn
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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_KeyOrderRecordUniqueCreateRefusesDuplicates proves a
// unique value-ordered create of the revised form over records that already
// hold two equal values is refused, whether the records committed in an
// earlier Update or are staged by earlier entries of the create's own Update
// (go-qrdb#2675, go-qrdb#2676): the result is the conflict refusal, and no
// index or catalog record is left behind.
func TestPebbleStateMachine_KeyOrderRecordUniqueCreateRefusesDuplicates(t *testing.T) {
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
	puts := func() []sm.Entry {
		return []sm.Entry{keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"), keyOrderPut(t, 3, 2, "a")}
	}
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			s := openExtendedStore(t)
			var results []sm.Result
			if grouping == "separate" {
				applyExtEntries(t, s, puts())
				results = applyExtEntries(t, s, []sm.Entry{create})
			} else {
				results = applyExtEntries(t, s, append(puts(), create))
			}
			got := results[len(results)-1]
			if want := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, want) {
				t.Fatalf("create result = %+v, want the conflict refusal %q", got, want)
			}
			if record := catalogRecord(t, s); record != nil {
				t.Fatalf("the refused create recorded a catalog definition %q", record)
			}
			if _, ok := s.indexes["by_n"]; ok {
				t.Fatal("the refused create left an index under its name")
			}
		})
	}
}

// TestPebbleStateMachine_KeyOrderRecordUniqueRebuildKeepsIndex proves the
// revised create that adopts an ordered unique index an earlier-form create
// built over duplicate values -- the earlier form skips the second -- is
// refused and leaves that index, its entries and its catalog record as they
// were (go-qrdb#2675).
func TestPebbleStateMachine_KeyOrderRecordUniqueRebuildKeepsIndex(t *testing.T) {
	s := openExtendedStore(t)
	applyExtEntries(t, s, []sm.Entry{
		keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"), keyOrderPut(t, 3, 2, "a"),
		keyOrderCreate(4, "n", protocol.IndexCreateOptions{KeyOrder: true, Unique: true}),
	})
	wantAnswers := storeAnswers(t, s)
	wantRecord := catalogRecord(t, s)
	if wantRecord == nil {
		t.Fatal("the earlier-form ordered create recorded no catalog definition")
	}

	results := applyExtEntries(t, s, []sm.Entry{
		keyOrderCreate(5, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true}),
	})
	if want := indexdef.UniqueConflict("by_n"); !bytes.Equal(results[0].Data, want) {
		t.Fatalf("revised create result = %+v, want the conflict refusal %q", results[0], want)
	}
	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after the refusal = %q, want %q", got, wantRecord)
	}
	if s.indexKeyOrderRecord["by_n"] {
		t.Fatal("the refused create marked the index as built by the revised form")
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("answers after the refusal = %v, want %v", got, wantAnswers)
	}
}

// TestPebbleStateMachine_KeyOrderRecordUniqueBackfillViolationFailsUpdate
// proves a unique violation the strict backfill of a revised unique create
// meets past the duplicate refusal -- a UniqueViolationError from the index
// insert itself -- fails the Update like any other insert failure, rather
// than commit the index without the entry: a fresh create leaves no index
// and no catalog record, a rebuild leaves the index, its answers and its
// catalog record as they were, lastApplied does not move, and a retry once
// the insert succeeds reaches the state of a replica that never failed.
func TestPebbleStateMachine_KeyOrderRecordUniqueBackfillViolationFailsUpdate(t *testing.T) {
	revised := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
	for _, tc := range []struct {
		name    string
		earlier []sm.Entry
	}{
		{name: "create"},
		{name: "rebuild", earlier: []sm.Entry{keyOrderCreate(9, "n", protocol.IndexCreateOptions{KeyOrder: true, Unique: true})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := append(keyOrderPuts(t, 1), tc.earlier...)
			s := openExtendedStore(t)
			applyExtEntries(t, s, before)
			wantRecord := catalogRecord(t, s)
			_, wantServed := s.indexes["by_n"]
			var wantAnswers map[string]map[string][]string
			if wantServed {
				wantAnswers = storeAnswers(t, s)
			}
			wantApplied, err := s.readLastApplied()
			if err != nil {
				t.Fatalf("readLastApplied: %v", err)
			}

			violation := &index.UniqueViolationError{IndexName: "by_n", FieldValue: []byte("a1"), ExistingKey: []byte("doc/0"), NewKey: []byte("doc/1")}
			orig := backfillPutHook
			backfillPutHook = func(key []byte) error {
				if string(key) == "doc/1" {
					return violation
				}
				return nil
			}
			err = s.Update(context.Background(), []sm.Entry{revised}, make([]sm.Result, 1))
			backfillPutHook = orig
			var dup *index.UniqueViolationError
			if !errors.As(err, &dup) {
				t.Fatalf("Update with a backfill unique violation: err = %v, want the violation", err)
			}

			if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
				t.Fatalf("catalog record after the failed Update = %q, want %q", got, wantRecord)
			}
			if s.indexKeyOrderRecord["by_n"] {
				t.Fatal("the failed create marked the index as built by the revised form")
			}
			if _, served := s.indexes["by_n"]; served != wantServed {
				t.Fatalf("index served after the failed Update = %v, want %v", served, wantServed)
			}
			if wantServed {
				if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
					t.Fatalf("answers after the failed Update = %v, want %v", got, wantAnswers)
				}
			}
			if applied, err := s.readLastApplied(); err != nil || applied != wantApplied {
				t.Fatalf("lastApplied after the failed Update = %d (%v), want %d", applied, err, wantApplied)
			}

			if err := s.Update(context.Background(), []sm.Entry{revised}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("Update retried: %v", err)
			}
			healthy := openExtendedStore(t)
			applyExtEntries(t, healthy, append(append(keyOrderPuts(t, 1), tc.earlier...), revised))
			if catalogRecord(t, healthy) == nil {
				t.Fatal("the healthy create recorded no catalog definition; the test proves nothing")
			}
			if got, want := catalogRecord(t, s), catalogRecord(t, healthy); !bytes.Equal(got, want) {
				t.Fatalf("catalog record after the retry = %q, want the healthy replica's %q", got, want)
			}
			if got, want := storeAnswers(t, s), storeAnswers(t, healthy); !sameKeyOrderAnswers(got, want) {
				t.Fatalf("answers after the retry = %v, want the healthy replica's %v", got, want)
			}
		})
	}
}

// openKeyOrderUniqueStore opens a store holding doc/0 and doc/1 with the
// value "a" and doc/2 with "b".
func openKeyOrderUniqueStore(t *testing.T) *PebbleStateMachine {
	t.Helper()
	s := NewPebbleStateMachine(nil)
	if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "a"), keyOrderPut(t, 3, 2, "b")})
	return s
}

func isConflict(data []byte) bool {
	return bytes.HasPrefix(data, protocol.EncodeAppError(protocol.AppErrorConflict, ""))
}

// TestPebbleStateMachine_KeyOrderUniqueDuplicatesRefused (go-qrdb#2752)
// proves a unique value-ordered create of the revised form that carries
// IndexCreateOptions.KeyOrderUnique is refused as a conflict over records
// that hold a value twice, as both engines refuse it, and leaves neither an
// index nor a catalog record.
func TestPebbleStateMachine_KeyOrderUniqueDuplicatesRefused(t *testing.T) {
	s := openKeyOrderUniqueStore(t)
	res := applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true})})
	if !isConflict(res[0].Data) {
		t.Fatalf("unique create over duplicates: result = %+v, want a conflict refusal", res[0])
	}
	if _, ok := s.indexes["by_n"]; ok {
		t.Fatal("refused create published the index")
	}
	if s.indexKeyOrderRecord["by_n"] {
		t.Fatal("refused create marked the index")
	}
	if catalogRecorded(t, s) {
		t.Fatal("refused create recorded the index in the catalog")
	}
}

// TestPebbleStateMachine_KeyOrderUniqueRefusalKeepsExistingIndex proves the
// refusal of a create that would rebuild an existing index at another value
// type leaves that index open, at its value type, serving what it served.
func TestPebbleStateMachine_KeyOrderUniqueRefusalKeepsExistingIndex(t *testing.T) {
	s := openKeyOrderUniqueStore(t)
	applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, Catalog: true})})
	wantType, prev := s.indexValueTypes["by_n"], s.indexes["by_n"]
	if prev == nil || !catalogRecorded(t, s) {
		t.Fatal("numeric create did not publish and record the index")
	}
	res := applyExtEntries(t, s, []sm.Entry{keyOrderCreate(11, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true})})
	if !isConflict(res[0].Data) {
		t.Fatalf("unique re-create over duplicates: result = %+v, want a conflict refusal", res[0])
	}
	if s.indexes["by_n"] != prev || s.indexValueTypes["by_n"] != wantType || !catalogRecorded(t, s) {
		t.Fatalf("refusal replaced the index: type %v, want %v", s.indexValueTypes["by_n"], wantType)
	}
}

// TestPebbleStateMachine_KeyOrderUniqueDuplicatesSkippedWithoutFlag proves a
// revised unique create without KeyOrderUnique -- the form the release that
// introduced KeyOrderRecord proposes and applies -- builds the index and
// skips the second record of the duplicated value, as that release does.
func TestPebbleStateMachine_KeyOrderUniqueDuplicatesSkippedWithoutFlag(t *testing.T) {
	s := openKeyOrderUniqueStore(t)
	res := applyExtEntries(t, s, []sm.Entry{keyOrderCreate(10, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true})})
	if isConflict(res[0].Data) || res[0].Value != 1 {
		t.Fatalf("unique create without KeyOrderUnique: result = %+v, want applied", res[0])
	}
	if _, ok := s.indexes["by_n"]; !ok || !catalogRecorded(t, s) {
		t.Fatal("create without KeyOrderUnique did not publish and record the index")
	}
}
