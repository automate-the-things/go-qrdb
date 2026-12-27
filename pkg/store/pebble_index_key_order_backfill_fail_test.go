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
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	pebble "github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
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
	legacyCfg := s.indexConfigs["by_n"]
	legacyField := s.indexFields["by_n"]

	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	err := s.Update(context.Background(), []sm.Entry{upgrade}, make([]sm.Result, 1))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}
	// The upgrade's definition is unique too (indexdef.RebuildOptions), so
	// uniqueness alone cannot tell the two apart: the text encoding the
	// upgrade moves the index to can, and the whole definition must be the
	// legacy one.
	if cfg, ok := s.indexConfigs["by_n"]; !ok || !reflect.DeepEqual(cfg, legacyCfg) || s.indexFields["by_n"] != legacyField {
		t.Fatalf("index definition after the failed upgrade = %+v on %q (held %v), want the legacy %+v on %q",
			cfg, s.indexFields["by_n"], ok, legacyCfg, legacyField)
	}
	if s.indexKeyOrderRecord["by_n"] {
		t.Fatal("the failed upgrade left the index marked as built by the revised form")
	}
	if err := s.Update(context.Background(), []sm.Entry{upgrade}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("upgrade retried: %v", err)
	}

	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), legacy, upgrade))
	if !healthy.indexConfigs["by_n"].Unique {
		t.Fatal("the healthy upgrade dropped uniqueness; the test proves nothing")
	}
	if healthy.indexConfigs["by_n"].TextEncoding == legacyCfg.TextEncoding {
		t.Fatal("the upgrade kept the legacy text encoding; the definition check proves nothing")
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

// failRollback fails an Update of s applying entry at its backfill while the
// lease table in storage does not decode, so the lessor cannot be rolled
// back either, and checks the Update's error names both failures. The
// damaged record is removed again before it returns.
func failRollback(t *testing.T, s *PebbleStateMachine, entry sm.Entry) {
	t.Helper()
	damaged := []byte(lease.TablePrefix + "l/damaged")
	if err := s.db.Set(damaged, []byte("x"), pebble.Sync); err != nil {
		t.Fatalf("plant the damaged lease record: %v", err)
	}
	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	err := s.Update(context.Background(), []sm.Entry{entry}, make([]sm.Result, 1))
	backfillPutHook = orig
	var corrupt *lease.CorruptTableError
	if !errors.Is(err, putFailed) || !errors.As(err, &corrupt) {
		t.Fatalf("Update with a failed backfill and rollback: err = %v, want both %v and a *lease.CorruptTableError", err, putFailed)
	}
	if err := s.db.Delete(damaged, pebble.Sync); err != nil {
		t.Fatalf("remove the damaged lease record: %v", err)
	}
}

// TestPebbleStateMachine_FailedRollbackRefusesLaterUpdates proves a failed
// Update whose lessor cannot be rolled back to committed storage does not
// carry on over leases storage does not hold: the Update's error names the
// rollback failure, every later Update is refused with it, the index the
// failed Update was rebuilding still answers under its prior definition, and
// a reopen serves Updates again.
func TestPebbleStateMachine_FailedRollbackRefusesLaterUpdates(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	open := func() *PebbleStateMachine {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		s.SetLessor(lease.NewLessor())
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	legacy := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
	upgrade := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})

	s := open()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), legacy))
	wantAnswers := storeAnswers(t, s)

	failRollback(t, s, upgrade)
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("index after the failed Update = %v, want the answers before it %v", got, wantAnswers)
	}
	err := s.Update(context.Background(), []sm.Entry{keyOrderPut(t, 12, 9, "z")}, make([]sm.Result, 1))
	var corrupt *lease.CorruptTableError
	if !errors.As(err, &corrupt) || !strings.Contains(err.Error(), "reopened") {
		t.Fatalf("Update after a failed rollback: err = %v, want the refusal naming the *lease.CorruptTableError", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("index after the reopen = %v, want the answers before the failed Update %v", got, wantAnswers)
	}
	if err := s.Update(context.Background(), []sm.Entry{upgrade}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("upgrade replayed after the reopen: %v", err)
	}
}

// TestPebbleStateMachine_FailedRollbackClearedByReopenSameInstance proves the
// refusal a failed rollback sets ends when the same instance is closed and
// opened again: Open rebuilds the lessor and the index set from storage, so
// the next Update applies, as it does on a fresh instance over the same
// directory.
func TestPebbleStateMachine_FailedRollbackClearedByReopenSameInstance(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s := NewPebbleStateMachine(nil)
	s.SetLessor(lease.NewLessor())
	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	legacy := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
	upgrade := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})

	applyExtEntries(t, s, append(keyOrderPuts(t, 1), legacy))
	wantAnswers := storeAnswers(t, s)

	failRollback(t, s, upgrade)
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := s.Open(context.Background(), dir, nil); err != nil {
		t.Fatalf("Open again: %v", err)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("index after the reopen = %v, want the answers before the failed Update %v", got, wantAnswers)
	}
	if err := s.Update(context.Background(), []sm.Entry{upgrade}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("upgrade replayed after reopening the same instance: %v", err)
	}
	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), legacy, upgrade))
	if got, want := storeAnswers(t, s), storeAnswers(t, healthy); !sameKeyOrderAnswers(got, want) {
		t.Fatalf("answers after the replay = %v, want the healthy replica's %v", got, want)
	}
}

// TestPebbleStateMachine_FailedRebuildAfterDropRestoresPreDropIndex proves
// a failed Update that drops an index and then rebuilds it under the same
// name serves again the index the name served before the drop -- the state
// committed storage still holds -- not the state the drop left in memory.
func TestPebbleStateMachine_FailedRebuildAfterDropRestoresPreDropIndex(t *testing.T) {
	legacy := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
	drop := sm.Entry{Index: 11, Cmd: mustEncode(protocol.EncodeIndexDrop("by_n"))}
	rebuild := keyOrderCreate(12, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true})

	s := openExtendedStore(t)
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), legacy))
	wantAnswers := storeAnswers(t, s)
	wantCfg := s.indexConfigs["by_n"]

	putFailed := errors.New("put failed")
	orig := backfillPutHook
	backfillPutHook = func([]byte) error { return putFailed }
	err := s.Update(context.Background(), []sm.Entry{drop, rebuild}, make([]sm.Result, 2))
	backfillPutHook = orig
	if !errors.Is(err, putFailed) {
		t.Fatalf("Update with a failed backfill put: err = %v, want %v", err, putFailed)
	}
	if _, held := s.indexes["by_n"]; !held {
		t.Fatal("the failed Update left the name serving no index; the drop was not committed")
	}
	if got := s.indexConfigs["by_n"]; !reflect.DeepEqual(got, wantCfg) {
		t.Fatalf("definition after the failed Update = %+v, want the pre-drop %+v", got, wantCfg)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("answers after the failed Update = %v, want the pre-drop answers %v", got, wantAnswers)
	}
}
