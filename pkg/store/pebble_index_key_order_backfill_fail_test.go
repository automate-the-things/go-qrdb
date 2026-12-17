package store

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_KeyOrderBackfillFailureFailsUpdate proves the
// backfill of a value-ordered text index of the revised form returns a
// storage failure (go-qrdb#2633): the Update fails and commits nothing, so
// the catalog record and lastApplied stay as they were. The failed Update
// stops the shard on that replica; a restart replays the entry from the
// applied index and reaches the index a healthy replica that applied the
// same entries holds.
func TestPebbleStateMachine_KeyOrderBackfillFailureFailsUpdate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	open := func() *PebbleStateMachine {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})
	rescope := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/0"})

	s := open()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), create))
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
	err = s.Update(context.Background(), []sm.Entry{rescope}, make([]sm.Result, 1))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}
	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after a failed backfill = %q, want %q", got, wantRecord)
	}
	if applied, err := s.readLastApplied(); err != nil || applied != wantApplied {
		t.Fatalf("lastApplied after a failed backfill = %d (%v), want %d", applied, err, wantApplied)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The restart serves the index committed storage holds and replays the
	// rescope, as a replica does from its applied index.
	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("index after a restart = %v, want the answers before the failed Update %v", got, wantAnswers)
	}
	if err := s.Update(context.Background(), []sm.Entry{rescope}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("rescope replayed: %v", err)
	}

	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), create, rescope))
	want := storeAnswers(t, healthy)
	if sameKeyOrderAnswers(want, wantAnswers) {
		t.Fatal("the rescope to one key changed no answer; the test proves nothing")
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, want) {
		t.Fatalf("index after the replay = %v, want the healthy replica's %v", got, want)
	}
	if got, w := catalogRecord(t, s), catalogRecord(t, healthy); !bytes.Equal(got, w) {
		t.Fatalf("catalog record after the replay = %q, want the healthy replica's %q", got, w)
	}
	if got, err := s.readLastApplied(); err != nil || got != 11 {
		t.Fatalf("lastApplied after the replay = %d (%v), want 11", got, err)
	}
}
