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

// TestPebbleStateMachine_KeyOrderFailedUpgradeKeepsLegacyDefinition proves a
// failed revised upgrade of an index with no catalog record -- a raw-text
// unique index an earlier release built -- leaves the index under its original
// definition on the open store (go-qrdb#2660, go-qrdb#2675): a retry of the
// same entry keeps the field and the uniqueness the original create chose, as
// a replica that never failed does, rather than build from the command's.
func TestPebbleStateMachine_KeyOrderFailedUpgradeKeepsLegacyDefinition(t *testing.T) {
	legacy := keyOrderCreate(10, "n", protocol.IndexCreateOptions{Unique: true})
	upgrade := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})

	s := openExtendedStore(t)
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), legacy))
	if catalogRecord(t, s) != nil {
		t.Fatal("the legacy create recorded a catalog definition; the test proves nothing")
	}

	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	err := s.Update(context.Background(), []sm.Entry{upgrade}, make([]sm.Result, 1))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}
	if cfg, ok := s.indexConfigs["by_n"]; !ok || !cfg.Unique {
		t.Fatalf("index definition after the failed upgrade = %+v (held %v), want the unique legacy one", cfg, ok)
	}
	if err := s.Update(context.Background(), []sm.Entry{upgrade}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("upgrade retried: %v", err)
	}

	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), legacy, upgrade))
	if !healthy.indexConfigs["by_n"].Unique {
		t.Fatal("the healthy upgrade dropped uniqueness; the test proves nothing")
	}
	if got, want := s.indexConfigs["by_n"], healthy.indexConfigs["by_n"]; got.Unique != want.Unique || got.TextEncoding != want.TextEncoding {
		t.Fatalf("definition after the retry = %+v, want the healthy replica's %+v", got, want)
	}
	if got, want := catalogRecord(t, s), catalogRecord(t, healthy); !bytes.Equal(got, want) {
		t.Fatalf("catalog record after the retry = %q, want the healthy replica's %q", got, want)
	}
	if got, want := storeAnswers(t, s), storeAnswers(t, healthy); !sameKeyOrderAnswers(got, want) {
		t.Fatalf("answers after the retry = %v, want the healthy replica's %v", got, want)
	}
}

// TestPebbleStateMachine_KeyOrderFailedRebuildDropsEarlierIndexWrites proves
// the index writes of entries ahead of a revised rebuild in the same Update
// are staged with it (go-qrdb#2676): when the rebuild's backfill fails, the
// put ahead of it leaves neither its record nor its index entry, so the index
// answers as it did before the Update, and a retry of both entries reaches
// the answers of a replica that never failed.
func TestPebbleStateMachine_KeyOrderFailedRebuildDropsEarlierIndexWrites(t *testing.T) {
	earlier := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true})
	put := keyOrderPut(t, 11, 9, "a")
	rebuild := keyOrderCreate(12, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})

	s := openExtendedStore(t)
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), earlier))
	wantAnswers := storeAnswers(t, s)

	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	err := s.Update(context.Background(), []sm.Entry{put, rebuild}, make([]sm.Result, 2))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("answers after the failed Update = %v, want those before it %v", got, wantAnswers)
	}

	if err := s.Update(context.Background(), []sm.Entry{put, rebuild}, make([]sm.Result, 2)); err != nil {
		t.Fatalf("Update retried: %v", err)
	}
	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), earlier, put, rebuild))
	want := storeAnswers(t, healthy)
	if sameKeyOrderAnswers(want, wantAnswers) {
		t.Fatal("the put changed no answer; the test proves nothing")
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, want) {
		t.Fatalf("answers after the retry = %v, want the healthy replica's %v", got, want)
	}
}
