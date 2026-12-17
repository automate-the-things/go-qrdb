package store

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_KeyOrderBackfillFailureFailsUpdate proves the
// backfill of a value-ordered text index of the revised form returns a
// storage failure (go-qrdb#2633): the Update fails, the index answers as it
// did before, its catalog record is unchanged and lastApplied does not
// advance.
func TestPebbleStateMachine_KeyOrderBackfillFailureFailsUpdate(t *testing.T) {
	s := openExtendedStore(t)
	applyExtEntries(t, s, append(keyOrderPuts(t, 3), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})))
	wantAnswers := storeAnswers(t, s)
	wantRecord := catalogRecord(t, s)
	if wantRecord == nil {
		t.Fatal("the ordered create recorded no catalog definition")
	}
	wantApplied, err := s.readLastApplied()
	if err != nil {
		t.Fatalf("readLastApplied: %v", err)
	}

	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	rescope := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/0"})
	err = s.Update(context.Background(), []sm.Entry{rescope}, make([]sm.Result, 1))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}

	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after a failed backfill = %q, want %q", got, wantRecord)
	}
	got := storeAnswers(t, s)
	if !maps.EqualFunc(got, wantAnswers, func(x, y map[string][]string) bool {
		return maps.EqualFunc(x, y, slices.Equal)
	}) {
		t.Fatalf("index after a failed backfill = %v, want the answers before it %v", got, wantAnswers)
	}
	applied, err := s.readLastApplied()
	if err != nil {
		t.Fatalf("readLastApplied: %v", err)
	}
	if applied != wantApplied {
		t.Fatalf("lastApplied after a failed backfill = %d, want %d", applied, wantApplied)
	}
}
