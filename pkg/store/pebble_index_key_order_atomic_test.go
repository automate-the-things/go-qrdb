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
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// catalogRecord returns the committed index-catalog record of by_n, nil when
// there is none.
func catalogRecord(t *testing.T, s *PebbleStateMachine) []byte {
	t.Helper()
	v, closer, err := s.db.Get(index.CatalogKey("by_n"))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		t.Fatalf("catalog get: %v", err)
	}
	defer func() { _ = closer.Close() }()
	return bytes.Clone(v)
}

// TestPebbleStateMachine_KeyOrderRebuildFailedCommitChangesNothing proves the
// clear, the backfill and the catalog record of a value-ordered rebuild are
// staged in one apply batch (go-qrdb#2633): an Update whose commit fails
// leaves the index's committed entries, its catalog record and lastApplied
// as they were. The failed Update stops the shard on that replica; a restart
// replays the command from the applied index and reaches the index a healthy
// replica that applied the same entries holds.
func TestPebbleStateMachine_KeyOrderRebuildFailedCommitChangesNothing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	open := func() *PebbleStateMachine {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}

	s := open()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})))
	wantAnswers := storeAnswers(t, s)
	wantRecord := catalogRecord(t, s)
	if wantRecord == nil {
		t.Fatal("the ordered create recorded no catalog definition")
	}
	wantApplied, err := s.readLastApplied()
	if err != nil {
		t.Fatalf("readLastApplied: %v", err)
	}

	// A rescope to one key rebuilds the index: it clears every entry and
	// backfills one. Its Update's commit fails.
	commitFailed := errors.New("commit failed")
	orig := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
	rescope := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/0"})
	err = s.Update(context.Background(), []sm.Entry{rescope}, make([]sm.Result, 1))
	commitPebbleBatch = orig
	if !errors.Is(err, commitFailed) {
		t.Fatalf("Update with a failed commit: err = %v, want %v", err, commitFailed)
	}
	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after a failed commit = %q, want %q", got, wantRecord)
	}
	if applied, err := s.readLastApplied(); err != nil || applied != wantApplied {
		t.Fatalf("lastApplied after a failed commit = %d (%v), want %d", applied, err, wantApplied)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The restart serves the index committed storage holds and replays the
	// rescope, as a replica does from its applied index.
	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after a restart = %q, want %q", got, wantRecord)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("index after a restart = %v, want the entries before the failed Update %v", got, wantAnswers)
	}
	if err := s.Update(context.Background(), []sm.Entry{rescope}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("rescope replayed: %v", err)
	}
	healthy := openExtendedStore(t)
	applyExtEntries(t, healthy, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}), rescope))
	wantRescoped := storeAnswers(t, healthy)
	if sameKeyOrderAnswers(wantRescoped, wantAnswers) {
		t.Fatal("the rescope to one key changed no answer; the test proves nothing")
	}
	if got, want := catalogRecord(t, s), catalogRecord(t, healthy); !bytes.Equal(got, want) {
		t.Fatalf("catalog record after the replay = %q, want the healthy replica's %q", got, want)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantRescoped) {
		t.Fatalf("index after the replay = %v, want the healthy replica's %v", got, wantRescoped)
	}
}

// sameKeyOrderAnswers reports whether two storeAnswers results are equal.
func sameKeyOrderAnswers(a, b map[string]map[string][]string) bool {
	return maps.EqualFunc(a, b, func(x, y map[string][]string) bool {
		return maps.EqualFunc(x, y, slices.Equal)
	})
}

// TestPebbleStateMachine_KeyOrderRebuildFailedCommitKeepsEarlierIndexWrites
// proves the index writes an earlier entry of the same Update makes to an
// index a later create of the revised form rebuilds are staged in the
// rebuild's apply batch (go-qrdb#2677): an Update whose commit fails leaves
// the index as committed storage held it before the Update, not with the
// entries of a put whose record never committed.
func TestPebbleStateMachine_KeyOrderRebuildFailedCommitKeepsEarlierIndexWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	open := func() *PebbleStateMachine {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	s := open()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})))
	wantAnswers := storeAnswers(t, s)

	// doc/0 moves from "a" to "a1": its put deletes one entry and writes
	// another before the rescope rebuilds the index. The Update's commit
	// fails.
	commitFailed := errors.New("commit failed")
	orig := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
	entries := []sm.Entry{
		keyOrderPut(t, 11, 0, "a1"),
		keyOrderCreate(12, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/"}),
	}
	err := s.Update(context.Background(), entries, make([]sm.Result, len(entries)))
	commitPebbleBatch = orig
	if !errors.Is(err, commitFailed) {
		t.Fatalf("Update with a failed commit: err = %v, want %v", err, commitFailed)
	}

	// The failed Update forgot the index; a restart restores it from
	// committed storage.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
		t.Fatalf("index after a failed Update = %v, want the entries before it %v", got, wantAnswers)
	}
}


// TestPebbleStateMachine_PrebindingCoversGuardedAndDelayedRebuilds proves
// the prebinding pass (bindRevisedRebuilds) finds a revised rebuild the
// Update carries inside an OpGuarded entry, and one a create without the
// key-order flags applies over an index the revised form recorded -- a
// create proposed before featuregate.IndexKeyOrder that commits late, which
// the handler rebuilds by the value-ordered path all the same
// (go-qrdb#2677). In each, the index writes of a put ahead of the rebuild
// are staged in the apply batch the rebuild commits: an Update whose commit
// fails leaves the index as committed storage held it before the Update.
func TestPebbleStateMachine_PrebindingCoversGuardedAndDelayedRebuilds(t *testing.T) {
	revised := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/"}
	guarded := func(t *testing.T, entry uint64, inner sm.Entry) sm.Entry {
		t.Helper()
		c, err := protocol.EncodeCompare([]byte("fence"), protocol.CompareTargetVersion, protocol.CompareResultEqual, nil, 0, 0, 0)
		if err != nil {
			t.Fatalf("EncodeCompare: %v", err)
		}
		cmd, err := protocol.EncodeGuarded([][]byte{c}, inner.Cmd)
		if err != nil {
			t.Fatalf("EncodeGuarded: %v", err)
		}
		return sm.Entry{Index: entry, Cmd: cmd}
	}
	rebuilds := map[string]func(t *testing.T) sm.Entry{
		"guarded": func(t *testing.T) sm.Entry {
			return guarded(t, 12, keyOrderCreate(12, "n", revised))
		},
		"delayed": func(*testing.T) sm.Entry {
			return keyOrderCreate(12, "n", protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "doc/"})
		},
	}
	for name, rebuild := range rebuilds {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			open := func() *PebbleStateMachine {
				t.Helper()
				s := NewPebbleStateMachine(nil)
				if _, err := s.Open(context.Background(), dir, nil); err != nil {
					t.Fatalf("Open: %v", err)
				}
				return s
			}
			s := open()
			applyExtEntries(t, s, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})))
			wantAnswers := storeAnswers(t, s)
			wantRecord := catalogRecord(t, s)

			// The pass binds the index the rebuild names before the first
			// entry applies.
			entries := []sm.Entry{keyOrderPut(t, 11, 0, "a1"), rebuild(t)}
			batch := s.db.NewIndexedBatch()
			s.bindRevisedRebuilds(batch, entries)
			if b, bound := s.batchBound["by_n"]; !bound || !b.early {
				t.Fatalf("the prebinding pass left by_n unbound (bound=%v)", bound)
			}
			s.unbindIndexes(false)
			_ = batch.Close()

			// doc/0 moves from "a" to "a1" ahead of the rebuild, whose
			// Update's commit fails: neither the put's index writes nor the
			// rebuild reach storage.
			commitFailed := errors.New("commit failed")
			orig := commitPebbleBatch
			commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
			err := s.Update(context.Background(), entries, make([]sm.Result, len(entries)))
			commitPebbleBatch = orig
			if !errors.Is(err, commitFailed) {
				t.Fatalf("Update with a failed commit: err = %v, want %v", err, commitFailed)
			}
			if err := s.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}
			s = open()
			defer func() { _ = s.Close(context.Background()) }()
			if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
				t.Fatalf("catalog record after a failed Update = %q, want %q", got, wantRecord)
			}
			if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, wantAnswers) {
				t.Fatalf("index after a failed Update = %v, want the entries before it %v", got, wantAnswers)
			}

			// The same Update, committed, takes the value-ordered path: the
			// rebuild records its definition.
			if err := s.Update(context.Background(), entries, make([]sm.Result, len(entries))); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if got := storeAnswers(t, s); sameKeyOrderAnswers(got, wantAnswers) {
				t.Fatal("the committed Update changed no answer; the test proves nothing")
			}
			if catalogRecord(t, s) == nil {
				t.Fatal("the committed rebuild left no catalog record")
			}
		})
	}
}
