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
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// errRecoveryCommit is the failure failRecovery and refuseRecovery give the
// commit of a snapshot recovery.
var errRecoveryCommit = errors.New("injected commit failure")

// failRecovery recovers s from snap with a commit that reaches storage and
// reports a failure, so storage holds the snapshot and no index is published.
func failRecovery(t *testing.T, s *PebbleStateMachine, snap []byte) {
	t.Helper()
	recoverWithCommit(t, s, snap, func(b *pebble.Batch) error {
		if err := b.Commit(pebble.Sync); err != nil {
			t.Errorf("commit of the recovery: %v", err)
		}
		return errRecoveryCommit
	})
}

// refuseRecovery recovers s from snap with a commit storage refuses, so it
// holds the data from before and no index is published.
func refuseRecovery(t *testing.T, s *PebbleStateMachine, snap []byte) {
	t.Helper()
	recoverWithCommit(t, s, snap, func(*pebble.Batch) error { return errRecoveryCommit })
}

// recoverWithCommit recovers s from snap through commit, whose failure the
// recovery must return.
func recoverWithCommit(t *testing.T, s *PebbleStateMachine, snap []byte, commit func(*pebble.Batch) error) {
	t.Helper()
	real := commitPebbleBatch
	commitPebbleBatch = commit
	defer func() { commitPebbleBatch = real }()
	if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(snap), nil); !errors.Is(err, errRecoveryCommit) {
		t.Fatalf("RecoverFromSnapshot over a failed commit = %v; want %v", err, errRecoveryCommit)
	}
}

// TestPebbleStateMachine_FailedRecoveryServesNothing checks that between a
// snapshot recovery that failed at its commit and the retry that succeeds,
// the store refuses every read, Update, snapshot and hash, naming the
// failure, rather than answering with no index published, and that the retry serves the
// snapshot's records and indexes again.
func TestPebbleStateMachine_FailedRecoveryServesNothing(t *testing.T) {
	s, _ := replaceLockSetup(t)
	snap := snapshotOf(t, s)
	scan := index.IndexScanRequest{IndexName: "a:b"}
	calls := map[string]func() error{
		"index Lookup": func() error { _, err := s.Lookup(context.Background(), scan); return err },
		"index definition Lookup": func() error {
			_, err := s.Lookup(context.Background(), index.IndexDefinitionRequest{IndexName: "a:b"})
			return err
		},
		"key Lookup":  func() error { _, err := s.Lookup(context.Background(), []byte("member/10")); return err },
		"BytesLookup": func() error { _, err := s.BytesLookup([]byte("member/10")); return err },
		"Update": func() error {
			_, err := applyAll(t, s, 30, putCmd("member/99", `{"badge":"99","team":"t"}`))
			return err
		},
		// A prepared snapshot holds a Pebble snapshot until it is saved, so
		// the call saves the one it prepares: the database closes with no
		// snapshot left open.
		"PrepareSnapshot": func() error {
			snapCtx, err := s.PrepareSnapshot()
			if err != nil {
				return err
			}
			return s.SaveSnapshot(context.Background(), snapCtx, io.Discard, nil)
		},
		"GetHash": func() error { _, err := s.GetHash(); return err },
	}
	failRecovery(t, s, snap)
	for name, call := range calls {
		if err := call(); !errors.Is(err, errRecoveryCommit) || !strings.Contains(err.Error(), "snapshot recovery did not complete") {
			t.Errorf("%s after the failed recovery = %v; want it refused until a recovery succeeds", name, err)
		}
	}

	if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(snap), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot retry: %v", err)
	}
	wantReplaceLockEntries(t, s, "after the retried recovery")
	if v, err := s.BytesLookup([]byte("member/99")); err == nil && len(v) != 0 {
		t.Errorf("the refused Update's record after the retry = %q; want none", v)
	}
	for name, call := range calls {
		if err := call(); err != nil {
			t.Errorf("%s after the retried recovery: %v", name, err)
		}
	}
	// Pebble refuses to close over a snapshot still open, so the close
	// reports any the calls above leaked.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close after the retried recovery: %v", err)
	}
}

// TestPebbleStateMachine_ReopenAfterFailedRecoveryRebindsLegacyIndexes
// checks that closing and opening the instance a snapshot recovery failed on
// leaves no index on the closed database: a handle from before refuses, an
// index created without a catalog record is forgotten until the replayed
// log creates it again, and the one it creates reads and writes the
// reopened database.
func TestPebbleStateMachine_ReopenAfterFailedRecoveryRebindsLegacyIndexes(t *testing.T) {
	s, _ := replaceLockSetup(t)
	snap := snapshotOf(t, s)
	old := map[string]index.Index{"a": s.indexes["a"], "a:b": s.indexes["a:b"]}
	failRecovery(t, s, snap)
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if applied, err := s.Open(context.Background(), "sm", nil); err != nil || applied != 0 {
		t.Fatalf("Open again = %d, %v; want a replay from the start", applied, err)
	}
	if len(s.indexes) != 0 {
		t.Errorf("indexes before the replay = %v; want none", s.indexes)
	}
	if _, err := applyAll(t, s, 10, createCmd("a", "badge", protocol.IndexCreateOptions{}), createCmd("a:b", "team", protocol.IndexCreateOptions{})); err != nil {
		t.Fatalf("replayed creates: %v", err)
	}
	// guard reports a call that reached the closed database, which panics.
	guard := func(what string, call func() error) (err error) {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("%s reached the closed database: %v", what, r)
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		return call()
	}
	for name, idx := range old {
		if s.indexes[name] == idx {
			t.Errorf("%s is still served by the handle of the closed database", name)
		}
		if err := guard("old "+name+" GetAll", func() error { _, err := idx.GetAll(); return err }); err == nil {
			t.Errorf("old %s GetAll after the reopen = nil; want it refused", name)
		}
		if err := guard("old "+name+" Put", func() error { return idx.Put([]byte("member/98"), []byte("t")) }); err == nil {
			t.Errorf("old %s Put after the reopen = nil; want it refused", name)
		}
		if err := guard(name+" GetAll", func() error { _, err := s.indexes[name].GetAll(); return err }); err != nil {
			t.Errorf("%s GetAll after the reopen: %v", name, err)
		}
	}
	if t.Failed() {
		return
	}
	if _, err := applyAll(t, s, 30, putCmd("member/99", `{"badge":"99","team":"t"}`)); err != nil {
		t.Fatalf("Update after the reopen: %v", err)
	}
	// The create indexed the snapshot's records, which the failed recovery
	// had committed.
	if got := indexKeys(t, s.indexes["a:b"], "t"); len(got) != replaceLockMembers+1 || !slices.Contains(got, "member/99") {
		t.Errorf("a:b after a put on the reopened store = %q; want member/99 and the snapshot's %d members", got, replaceLockMembers)
	}
	if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(snap), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot after the reopen: %v", err)
	}
	wantReplaceLockEntries(t, s, "after the recovery")
}

// TestPebbleStateMachine_ReplayAfterFailedRecoveryKeepsRecordsFromBeforeAnIndex
// checks that a log replayed from its start, after a snapshot recovery
// failed once it had committed and the instance was reopened, reaches the
// records it reached first: two puts of one value from before a unique
// index existed are both kept, and the index binds from its create on.
func TestPebbleStateMachine_ReplayAfterFailedRecoveryKeepsRecordsFromBeforeAnIndex(t *testing.T) {
	s, _ := openIndexedSealable(t)
	replay := func(what string) {
		t.Helper()
		// The puts are applied in an Update of their own, ahead of the
		// create that indexes them.
		res, err := applyAll(t, s, 2, putCmd("member/1", `{"badge":"7"}`), putCmd("member/2", `{"badge":"7"}`))
		if err != nil {
			t.Fatalf("%s: puts: %v", what, err)
		}
		later, err := applyAll(t, s, 4,
			createCmd("u", "badge", protocol.IndexCreateOptions{Unique: true}),
			putCmd("member/3", `{"badge":"7"}`))
		if err != nil {
			t.Fatalf("%s: create: %v", what, err)
		}
		res = append(res, later...)
		for i, refused := range []bool{false, false, false, true} {
			if _, got := protocol.DecodeAppError(res[i].Data); got != refused {
				t.Errorf("%s: entry %d refused = %v (%q); want %v", what, i, got, res[i].Data, refused)
			}
		}
		for _, key := range []string{"member/1", "member/2"} {
			if v, err := s.BytesLookup([]byte(key)); err != nil || len(v) == 0 {
				t.Errorf("%s: %s = %q, %v; want it kept", what, key, v, err)
			}
		}
	}
	replay("first run")
	failRecovery(t, s, snapshotOf(t, s))
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if applied, err := s.Open(context.Background(), "sm", nil); err != nil || applied != 0 {
		t.Fatalf("Open again = %d, %v; want a replay from the start", applied, err)
	}
	replay("replay")
}

// TestPebbleStateMachine_ReopenRebindsLegacyIndexes checks that an ordinary
// close and reopen of an instance, which replays nothing, keeps an index
// created without a catalog record and binds it to the reopened database.
func TestPebbleStateMachine_ReopenRebindsLegacyIndexes(t *testing.T) {
	s, _ := replaceLockSetup(t)
	old := s.indexes["a"]
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if applied, err := s.Open(context.Background(), "sm", nil); err != nil || applied == 0 {
		t.Fatalf("Open again = %d, %v; want it to resume", applied, err)
	}
	if s.indexes["a"] == old {
		t.Error("a is still served by the handle of the closed database")
	}
	wantReplaceLockEntries(t, s, "after the reopen")
}

// TestPebbleStateMachine_ReopenAfterRefusedRecoveryKeepsLegacyIndexes checks
// that a store reopened after a snapshot recovery whose commit storage
// refused resumes over the data it held, with the indexes the recovery
// withdrew: the log replays no create, so an index without a catalog record
// would otherwise be lost to this replica alone.
func TestPebbleStateMachine_ReopenAfterRefusedRecoveryKeepsLegacyIndexes(t *testing.T) {
	s, _ := replaceLockSetup(t)
	old := s.indexes["a"]
	refuseRecovery(t, s, snapshotOf(t, s))
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if applied, err := s.Open(context.Background(), "sm", nil); err != nil || applied == 0 {
		t.Fatalf("Open again = %d, %v; want it to resume", applied, err)
	}
	var closed *index.ClosedError
	if _, err := old.GetAll(); !errors.As(err, &closed) {
		t.Errorf("GetAll on the handle from before = %v; want index.ClosedError", err)
	}
	wantReplaceLockEntries(t, s, "after the reopen")
}

// TestPebbleStateMachine_RecoveryEndsTheFailedRollbackRefusal checks the
// refusal a failed rollback sets ends with a snapshot recovery that
// succeeds, which rebuilds the lessor and the index set the rollback could
// not, and not with one that fails.
func TestPebbleStateMachine_RecoveryEndsTheFailedRollbackRefusal(t *testing.T) {
	s := NewPebbleStateMachine(nil)
	s.SetLessor(lease.NewLessor())
	if _, err := s.Open(context.Background(), filepath.Join(t.TempDir(), "db"), nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1),
		keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))
	want := storeAnswers(t, s)
	snap := snapshotOf(t, s)
	failRollback(t, s, keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}))
	put := func() error {
		_, err := applyAll(t, s, 20, putCmd("later", `{}`))
		return err
	}
	if err := put(); err == nil {
		t.Fatal("Update after the failed rollback = nil; want it refused")
	}
	failRecovery(t, s, snap)
	if s.resyncErr == nil {
		t.Error("a failed recovery ended the failed rollback's refusal")
	}
	if err := put(); err == nil {
		t.Error("Update after the failed recovery = nil; want it refused")
	}
	if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(snap), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if got := storeAnswers(t, s); !sameKeyOrderAnswers(got, want) {
		t.Errorf("index after the recovery = %v; want %v", got, want)
	}
	if err := put(); err != nil {
		t.Errorf("Update after the recovery = %v; want it applied", err)
	}
}

// TestPebbleStateMachine_OnlyOverlappingCreatesStageWithARevisedRebuild
// checks a create sharing an Update with a revised rebuild stages its
// entries in the update batch only when its key range overlaps the rebuilt
// index's: one apart from it builds in chunks, so the batch does not grow
// with the records it indexes.
func TestPebbleStateMachine_OnlyOverlappingCreatesStageWithARevisedRebuild(t *testing.T) {
	const records = 200
	for name, staged := range map[string]bool{"by_m": false, "by_n:m": true} {
		t.Run(name, func(t *testing.T) {
			s := openExtendedStore(t)
			applyExtEntries(t, s, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true})))
			puts := make([][]byte, records)
			for i := range puts {
				puts[i] = putCmd(fmt.Sprintf("m/%04d", i), fmt.Sprintf(`{"m":"%04d"}`, i))
			}
			if _, err := applyAll(t, s, 11, puts...); err != nil {
				t.Fatalf("puts: %v", err)
			}

			sizes := make(map[string]int)
			indexCreateHook = func(created string, batch *pebble.Batch) { sizes[created] = batch.Len() }
			defer func() { indexCreateHook = nil }()
			cmds := [][]byte{
				keyOrderCreate(0, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}).Cmd,
				createCmd(name, "m", protocol.IndexCreateOptions{}),
				createCmd("last", "absent", protocol.IndexCreateOptions{}),
			}
			if _, err := applyAll(t, s, 1000, cmds...); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if grew := sizes["last"] - sizes[name]; (grew >= records) != staged {
				t.Errorf("the create of %s grew the update batch by %d bytes for %d records; want its entries staged there: %v", name, grew, records, staged)
			}
			if all, err := s.indexes[name].GetAll(); err != nil || len(all) != records {
				t.Errorf("%s holds %d entries, %v; want %d", name, len(all), err, records)
			}
		})
	}
}
