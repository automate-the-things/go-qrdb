package store

import (
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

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
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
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
		keyOrderCreate(5, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true}),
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
