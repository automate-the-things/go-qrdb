// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

const replaceLockMembers = 5

// replaceLockSetup opens a sealable store whose members hold a badge and a
// team, with the legacy text index "a" on badge and "a:b" on team: the key
// range of "a" holds every entry of "a:b".
func replaceLockSetup(t *testing.T) (*PebbleStateMachine, *sealableBarrierFS) {
	t.Helper()
	s, fs := openIndexedSealable(t)
	cmds := make([][]byte, 0, replaceLockMembers)
	for i := 0; i < replaceLockMembers; i++ {
		cmds = append(cmds, mustEncode(kv.EncodePut([]byte(fmt.Sprintf("member/%d", i+10)), []byte(fmt.Sprintf(`{"badge":"%d","team":"t"}`, i+1)))))
	}
	if _, err := applyAll(t, s, 2, cmds...); err != nil {
		t.Fatalf("setup puts: %v", err)
	}
	if _, err := applyAll(t, s, 10, createCmd("a", "badge", protocol.IndexCreateOptions{}), createCmd("a:b", "team", protocol.IndexCreateOptions{})); err != nil {
		t.Fatalf("setup creates: %v", err)
	}
	for _, name := range []string{"a", "a:b"} {
		if _, ok := s.indexes[name]; !ok {
			t.Fatalf("setup did not publish %s", name)
		}
	}
	if all, err := s.indexes["a:b"].GetAll(); err != nil || len(all) != replaceLockMembers {
		t.Fatalf("a:b before the replacement = %q, %v; want all %d members", all, err, replaceLockMembers)
	}
	return s, fs
}

// replaceA applies, at entry index at, the in-place replacement of "a" by a
// numeric index, running during after the backfill's n-th entry, and
// returns the update's error and whether during ran.
func replaceA(t *testing.T, s *PebbleStateMachine, at uint64, n int, during func()) (error, bool) {
	t.Helper()
	inserted, ran := 0, false
	backfillEntryHook = func() {
		if inserted++; inserted == n {
			during()
			ran = true
		}
	}
	defer func() { backfillEntryHook = nil }()
	_, err := applyAll(t, s, at, createCmd("a", "badge", protocol.IndexCreateOptions{Numeric: true}))
	return err, ran
}

// interruptReplaceA seals the barrier during an in-place replacement of
// "a", leaving the build abandoned and the barrier sealed.
func interruptReplaceA(t *testing.T, s *PebbleStateMachine, fs *sealableBarrierFS) {
	t.Helper()
	err, ran := replaceA(t, s, 20, 2, func() { fs.sealed.Store(true) })
	if !ran {
		t.Fatal("the seal never landed during the replacement's backfill")
	}
	wantSealedErr(t, "replacement of a sealed mid-backfill", err)
	if len(s.abandonedBuilds) == 0 {
		t.Fatal("the interrupted replacement recorded no abandoned build")
	}
}

// wantReplaceLockEntries fails unless "a" answers each member under its
// own badge and "a:b" answers every member under the team. GetAll cannot
// tell: a GetAll on "a" also scans the range of "a:b" and deduplicates the
// entity keys, so it answers every member with each badge entry missing.
func wantReplaceLockEntries(t *testing.T, s *PebbleStateMachine, what string) {
	t.Helper()
	for i := 0; i < replaceLockMembers; i++ {
		badge, member := fmt.Sprintf("%d", i+1), fmt.Sprintf("member/%d", i+10)
		got, err := s.indexes["a"].Get([]byte(badge))
		if err != nil || len(got) != 1 || string(got[0]) != member {
			t.Errorf("%s: a.Get(%q) = %q, %v; want [%s]", what, badge, got, err, member)
		}
	}
	got, err := s.indexes["a:b"].Get([]byte("t"))
	if err != nil || len(got) != replaceLockMembers {
		t.Errorf("%s: a:b.Get(\"t\") = %q, %v; want all %d members", what, got, err, replaceLockMembers)
	}
}

func wantReplacing(t *testing.T, what string, err error) {
	t.Helper()
	var replacing *indexReplacingError
	if !errors.As(err, &replacing) {
		t.Errorf("%s = %v; want *indexReplacingError", what, err)
	}
}

// TestPebbleStateMachine_ReplaceHoldsOverlappingIndexRanges checks a direct
// call to an index whose key range a replacement's clear covers ("a:b"
// under a replacement of "a") stays out of it as a call to the replaced
// name does: refused while the replacement is in flight, and while its
// interrupted build is not put back yet, and served whole once it is.
func TestPebbleStateMachine_ReplaceHoldsOverlappingIndexRanges(t *testing.T) {
	t.Run("in flight", func(t *testing.T) {
		s, _ := replaceLockSetup(t)
		child := s.indexes["a:b"]
		var getErr, putErr error
		err, ran := replaceA(t, s, 20, 2, func() {
			_, getErr = child.GetAll()
			putErr = child.Put([]byte("member/99"), []byte("t"))
		})
		if err != nil || !ran {
			t.Fatalf("replacement of a = %v (hook ran %v); want it applied", err, ran)
		}
		wantReplacing(t, "a:b GetAll during the replacement of a", getErr)
		wantReplacing(t, "a:b Put during the replacement of a", putErr)
	})
	t.Run("interrupted", func(t *testing.T) {
		s, fs := replaceLockSetup(t)
		child := s.indexes["a:b"]
		interruptReplaceA(t, s, fs)
		fs.sealed.Store(false)
		s.mu.RLock()
		_, getErr := child.GetAll()
		putErr := child.Put([]byte("member/99"), []byte("t"))
		s.mu.RUnlock()
		wantReplacing(t, "a:b GetAll before the undo", getErr)
		wantReplacing(t, "a:b Put before the undo", putErr)
		all, err := child.GetAll()
		if err != nil || len(all) != replaceLockMembers {
			t.Fatalf("a:b after the undo = %q, %v; want all %d members", all, err, replaceLockMembers)
		}
	})
}

// TestPebbleStateMachine_LegacyReplaceKeepsChildIndexEntries checks that a
// legacy replacement of "a" that commits leaves the entries of "a:b", whose
// key range that of "a" holds, in place, whether it builds in place or is
// staged in its Update after a write of the child, and replaces every entry
// of its own.
func TestPebbleStateMachine_LegacyReplaceKeepsChildIndexEntries(t *testing.T) {
	numeric := createCmd("a", "badge", protocol.IndexCreateOptions{Numeric: true})
	for name, tc := range map[string]struct {
		cmds    [][]byte
		members int
	}{
		"in place":                   {cmds: [][]byte{numeric}, members: replaceLockMembers},
		"after a put":                {cmds: [][]byte{putCmd("member/99", `{"badge":"99","team":"t"}`), numeric}, members: replaceLockMembers + 1},
		"after a delete":             {cmds: [][]byte{mustEncode(kv.EncodeDelete([]byte("member/10"))), numeric}, members: replaceLockMembers - 1},
		"with a grandchild in place": {cmds: [][]byte{createCmd("a:b:c", "team", protocol.IndexCreateOptions{}), numeric}, members: replaceLockMembers},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := replaceLockSetup(t)
			if _, err := applyAll(t, s, 20, tc.cmds...); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if s.indexValueTypes["a"] != index.IndexValueTypeNumeric {
				t.Fatal("a was not replaced")
			}
			if got := indexKeys(t, s.indexes["a:b"], "t"); len(got) != tc.members {
				t.Errorf("a:b under t after the replacement = %q; want %d members", got, tc.members)
			}
			if got := indexKeys(t, s.indexes["a"], "2"); len(got) != 1 || got[0] != "member/11" {
				t.Errorf("a under 2 after the replacement = %q; want [member/11]", got)
			}
			// The text entry of badge 2 is gone: its key is in the range of
			// "a" and outside that of "a:b".
			if _, closer, err := s.db.Get([]byte("idx:a:2:member/11\x00\x00\x00\x09")); err == nil {
				_ = closer.Close()
				t.Error("the replaced text entry of a is still stored")
			}
		})
	}
}

// TestPebbleStateMachine_SnapshotRecoveryReleasesAbandonedReplacement
// checks a snapshot recovery that discards an interrupted replacement's
// build also releases its name: a direct call to the restored index is
// served, not refused as replacing.
func TestPebbleStateMachine_SnapshotRecoveryReleasesAbandonedReplacement(t *testing.T) {
	s, fs := replaceLockSetup(t)
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var snap bytes.Buffer
	if err := s.SaveSnapshot(context.Background(), snapCtx, &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	interruptReplaceA(t, s, fs)
	fs.sealed.Store(false)
	if err := s.RecoverFromSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	for _, name := range []string{"a", "a:b"} {
		idx, ok := s.indexes[name]
		if !ok {
			t.Fatalf("recovery did not restore %s", name)
		}
		if _, err := idx.GetAll(); err != nil {
			t.Errorf("%s GetAll after the recovery = %v; want it served", name, err)
		}
	}
	wantReplaceLockEntries(t, s, "after the recovery")
	if len(s.replacing.held) != 0 {
		t.Errorf("names held after the recovery = %v; want none", s.replacing.held)
	}
}

// TestPebbleStateMachine_ReplacingGateReturnsSealRefusal checks a direct
// call that finds an interrupted replacement's build while the barrier is
// still sealed answers with the seal's refusal, not as replacing: the
// barrier refused the undo, not an update in progress.
func TestPebbleStateMachine_ReplacingGateReturnsSealRefusal(t *testing.T) {
	s, fs := replaceLockSetup(t)
	interruptReplaceA(t, s, fs)
	for _, name := range []string{"a", "a:b"} {
		_, err := s.indexes[name].GetAll()
		wantSealedErr(t, name+" GetAll on the sealed barrier after the interrupted replacement", err)
		var replacing *indexReplacingError
		if errors.As(err, &replacing) {
			t.Errorf("%s GetAll on the sealed barrier = %v; want no *indexReplacingError", name, err)
		}
	}
	fs.sealed.Store(false)
	if all, err := s.indexes["a:b"].GetAll(); err != nil || len(all) != replaceLockMembers {
		t.Fatalf("a:b after the unseal = %q, %v; want all %d members", all, err, replaceLockMembers)
	}
}

// TestPebbleStateMachine_ReplaceLocksForgetDroppedNames checks the replace
// registry keeps no trace of a name once its replacement and its direct
// calls are over: creating, calling, replacing and dropping indexes under
// ever new names leaves it empty.
func TestPebbleStateMachine_ReplaceLocksForgetDroppedNames(t *testing.T) {
	s, _ := replaceLockSetup(t)
	at := uint64(20)
	for i := 0; i < 8; i++ {
		name := fmt.Sprintf("tmp%d", i)
		drop, err := protocol.EncodeIndexDrop(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := applyAll(t, s, at, createCmd(name, "badge", protocol.IndexCreateOptions{})); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if _, err := s.indexes[name].GetAll(); err != nil {
			t.Fatalf("%s GetAll: %v", name, err)
		}
		if _, err := applyAll(t, s, at+1, createCmd(name, "badge", protocol.IndexCreateOptions{Numeric: true})); err != nil {
			t.Fatalf("replace %s: %v", name, err)
		}
		if s.indexValueTypes[name] != index.IndexValueTypeNumeric {
			t.Fatalf("replace %s did not publish the numeric index", name)
		}
		if _, err := s.indexes[name].GetAll(); err != nil {
			t.Fatalf("%s GetAll after the replace: %v", name, err)
		}
		if _, err := applyAll(t, s, at+2, drop); err != nil {
			t.Fatalf("drop %s: %v", name, err)
		}
		at += 3
	}
	s.replacing.mu.Lock()
	defer s.replacing.mu.Unlock()
	if len(s.replacing.held) != 0 || len(s.replacing.calls) != 0 {
		t.Errorf("replace registry after the dropped names = held %v, calls %v; want both empty", s.replacing.held, s.replacing.calls)
	}
}

// TestPebbleStateMachine_SnapshotRecoveryHoldsAbandonedRangesUntilRestored
// checks a snapshot recovery that discards an interrupted replacement's
// build keeps its range held until the snapshot commits and the indexes are
// restored: a direct read or write on a handle of the index or of one under
// it, made after the recovery cleared storage, is refused as replacing, so
// it neither reads the emptied range nor writes into it a key the snapshot
// never held; once the recovery returns the restored indexes are served
// whole.
func TestPebbleStateMachine_SnapshotRecoveryHoldsAbandonedRangesUntilRestored(t *testing.T) {
	s, fs := replaceLockSetup(t)
	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var snap bytes.Buffer
	if err := s.SaveSnapshot(context.Background(), snapCtx, &snap, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	interruptReplaceA(t, s, fs)
	fs.sealed.Store(false)
	old := map[string]index.Index{"a": s.indexes["a"], "a:b": s.indexes["a:b"]}
	ran := false
	recoverClearedHook = func() {
		ran = true
		for name, idx := range old {
			_, getErr := idx.GetAll()
			wantReplacing(t, name+" GetAll after the recovery cleared storage", getErr)
			putErr := idx.Put([]byte("member/99"), []byte("t"))
			wantReplacing(t, name+" Put after the recovery cleared storage", putErr)
		}
	}
	defer func() { recoverClearedHook = nil }()
	if err := s.RecoverFromSnapshot(context.Background(), &snap, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if !ran {
		t.Fatal("recoverClearedHook never ran")
	}
	wantReplaceLockEntries(t, s, "after the recovery")
}

// TestPebbleStateMachine_FailedSnapshotRecoveryKeepsRangesHeld checks a
// snapshot recovery that fails after clearing storage, on a snapshot cut
// short in its header or in its entries, with or without an interrupted
// replacement's build to discard, keeps every index range held: a direct
// read or write on a handle from before the recovery is refused as
// replacing rather than answering from the cleared range. A retry with the
// whole snapshot restores the indexes, serves them whole and releases every
// name.
func TestPebbleStateMachine_FailedSnapshotRecoveryKeepsRangesHeld(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		for cut, keep := range map[string]func(int) int{
			"header":  func(int) int { return 0 },
			"entries": func(n int) int { return n / 2 },
		} {
			t.Run(fmt.Sprintf("%s cut, interrupted %v", cut, interrupted), func(t *testing.T) {
				s, fs := replaceLockSetup(t)
				snapCtx, err := s.PrepareSnapshot()
				if err != nil {
					t.Fatalf("PrepareSnapshot: %v", err)
				}
				var snap bytes.Buffer
				if err := s.SaveSnapshot(context.Background(), snapCtx, &snap, nil); err != nil {
					t.Fatalf("SaveSnapshot: %v", err)
				}
				if interrupted {
					interruptReplaceA(t, s, fs)
					fs.sealed.Store(false)
				}
				old := map[string]index.Index{"a": s.indexes["a"], "a:b": s.indexes["a:b"]}
				short := bytes.NewReader(snap.Bytes()[:keep(snap.Len())])
				if err := s.RecoverFromSnapshot(context.Background(), short, nil); err == nil {
					t.Fatal("RecoverFromSnapshot of a cut snapshot = nil; want an error")
				}
				for name, idx := range old {
					all, getErr := idx.GetAll()
					wantReplacing(t, name+" GetAll after the failed recovery", getErr)
					if getErr == nil {
						t.Errorf("%s GetAll after the failed recovery answered %q from the cleared range", name, all)
					}
					wantReplacing(t, name+" Put after the failed recovery", idx.Put([]byte("member/99"), []byte("t")))
				}
				if err := s.RecoverFromSnapshot(context.Background(), bytes.NewReader(snap.Bytes()), nil); err != nil {
					t.Fatalf("RecoverFromSnapshot retry: %v", err)
				}
				wantReplaceLockEntries(t, s, "after the retried recovery")
				s.replacing.mu.Lock()
				defer s.replacing.mu.Unlock()
				if len(s.replacing.held) != 0 || len(s.recoveryHeld) != 0 {
					t.Errorf("after the retried recovery: held %v, recovery held %v; want none", s.replacing.held, s.recoveryHeld)
				}
			})
		}
	}
}

// TestPebbleStateMachine_ReplaceWaitsForAdmittedOverlappingCall checks a
// replacement of "a" waits, before it empties its range, for a direct call
// to "a:b" admitted before it began: the replacement holds "a" and goes no
// further while the call is open, and the call reads every entry of "a:b".
func TestPebbleStateMachine_ReplaceWaitsForAdmittedOverlappingCall(t *testing.T) {
	s, _ := replaceLockSetup(t)
	child := s.indexes["a:b"]
	admitted, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	indexAdmittedHook = func() {
		once.Do(func() {
			close(admitted)
			<-release
		})
	}
	defer func() { indexAdmittedHook = nil }()
	var backfilled atomic.Bool
	backfillEntryHook = func() { backfilled.Store(true) }
	defer func() { backfillEntryHook = nil }()

	type getAll struct {
		all [][]byte
		err error
	}
	childDone := make(chan getAll, 1)
	go func() {
		all, err := child.GetAll()
		childDone <- getAll{all, err}
	}()
	<-admitted

	replaced := make(chan error, 1)
	go func() {
		_, err := applyAll(t, s, 20, createCmd("a", "badge", protocol.IndexCreateOptions{Numeric: true}))
		replaced <- err
	}()
	held := func() bool {
		s.replacing.mu.Lock()
		defer s.replacing.mu.Unlock()
		_, ok := s.replacing.held["a"]
		return ok
	}
	for deadline := time.Now().Add(10 * time.Second); !held(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			close(release)
			t.Fatal("the replacement never held a")
		}
	}
	time.Sleep(100 * time.Millisecond)
	if backfilled.Load() {
		t.Error("the replacement emptied and rebuilt the range of a while a call to a:b was admitted")
	}
	var replaceErr error
	ended := false
	select {
	case replaceErr = <-replaced:
		ended = true
		t.Errorf("the replacement of a ended (%v) while a call to a:b was admitted", replaceErr)
	default:
	}
	close(release)
	if got := <-childDone; got.err != nil || len(got.all) != replaceLockMembers {
		t.Errorf("a:b GetAll admitted before the replacement = %q, %v; want all %d members", got.all, got.err, replaceLockMembers)
	}
	if !ended {
		replaceErr = <-replaced
	}
	if err := replaceErr; err != nil {
		t.Fatalf("replacement of a = %v; want it applied", err)
	}
	if !backfilled.Load() {
		t.Error("the replacement of a never rebuilt its range")
	}
}

// TestPebbleStateMachine_ReplacingGateReturnsCleanupStorageError checks a
// direct call that finds an interrupted replacement's build, and whose
// undo of it is admitted but fails in storage, answers with that storage
// error, not as replacing, and leaves the build recorded and its range
// held; a later call, once storage works, puts the build back and is
// served whole.
func TestPebbleStateMachine_ReplacingGateReturnsCleanupStorageError(t *testing.T) {
	s, fs := replaceLockSetup(t)
	interruptReplaceA(t, s, fs)
	fs.sealed.Store(false)
	injected := errors.New("injected storage failure")
	abandonedBuildClearFailHook = func(string) error { return injected }
	defer func() { abandonedBuildClearFailHook = nil }()
	for _, name := range []string{"a", "a:b"} {
		_, err := s.indexes[name].GetAll()
		if !errors.Is(err, injected) {
			t.Errorf("%s GetAll while the undo fails in storage = %v; want the storage error", name, err)
		}
		var replacing *indexReplacingError
		if errors.As(err, &replacing) {
			t.Errorf("%s GetAll while the undo fails in storage = %v; want no *indexReplacingError", name, err)
		}
	}
	s.replacing.mu.Lock()
	_, held := s.replacing.held["a"]
	s.replacing.mu.Unlock()
	if !held || len(s.abandonedBuilds) == 0 {
		t.Fatalf("after the failed undo: a held %v, abandoned builds %v; want both kept", held, s.abandonedBuilds)
	}
	abandonedBuildClearFailHook = nil
	wantReplaceLockEntries(t, s, "after the retried undo")
	if len(s.abandonedBuilds) != 0 {
		t.Errorf("abandoned builds after the retried undo = %v; want none", s.abandonedBuilds)
	}
}
