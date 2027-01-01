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
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// openMVCCWithHub opens an MVCC state machine with a watch hub and puts keys.
func openMVCCWithHub(t *testing.T, hub *watch.Hub, keys ...string) *MVCCStateMachine {
	t.Helper()
	s := NewMVCCStateMachine(&pebble.Options{FS: vfs.NewMem()})
	s.SetWatchHub(hub)
	open := func(*pebble.Options) recoverer { return s }
	openRecoverer(t, open, nil, keys...)
	return s
}

// startRevisionWatch opens a watch on key replaying from revision 1 and
// returns its error, cancelling any watch it opened.
func startRevisionWatch(hub *watch.Hub, key string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := hub.Watch(ctx, key, watch.WithStartRevision(1))
	return err
}

// TestRecoverFromSnapshot_NoHistoryReplayDuringRecovery checks a recovery
// detaches the hub's history until its admission is done: a start-revision
// watch opened while the recovery runs gets ErrStartRevisionUnsupported
// rather than replaying through the recovery's admitted reader, and one
// opened after it replays from the recovered engine (finding 2, #1868).
func TestRecoverFromSnapshot_NoHistoryReplayDuringRecovery(t *testing.T) {
	src := openRecoverer(t, recoverFamilies[0].open, &pebble.Options{FS: vfs.NewMem()}, "a", "b")
	want := snapshotOf(t, src)

	hub := watch.NewHub()
	dst := openMVCCWithHub(t, hub, "old")
	if err := startRevisionWatch(hub, "old"); err != nil {
		t.Fatalf("start-revision watch before recovery = %v, want nil", err)
	}

	var during error
	recoverClearedHook = func() { during = startRevisionWatch(hub, "a") }
	defer func() { recoverClearedHook = nil }()

	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(want), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if !errors.Is(during, watch.ErrStartRevisionUnsupported) {
		t.Fatalf("start-revision watch during recovery = %v, want ErrStartRevisionUnsupported", during)
	}
	if err := startRevisionWatch(hub, "a"); err != nil {
		t.Fatalf("start-revision watch after recovery = %v, want nil", err)
	}
}

// TestRecoverFromSnapshot_CloseFencesInFlightReplay pins the interleaving
// behind #2022: a start-revision watch whose replay loaded the history
// binding before the state machine closed reads the revision index after the
// close. That read must be refused with storage.ClosedError, not reach the
// closed Pebble database (which panics with "pebble: closed").
func TestRecoverFromSnapshot_CloseFencesInFlightReplay(t *testing.T) {
	src := openRecoverer(t, recoverFamilies[0].open, &pebble.Options{FS: vfs.NewMem()}, "a", "b")
	want := snapshotOf(t, src)

	hub := watch.NewHub()
	dst := openMVCCWithHub(t, hub, "old")
	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(want), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}

	// What an in-flight replay holds: the recovered engine's revision index,
	// read by the replay goroutine outside every state machine lock.
	history := dst.engine.Store()
	rev := history.CurrentRevision()
	if err := dst.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err := history.ScanChanges(1, rev, func([]byte) bool { return true }, func(mvcc.Change) bool { return true })
	var closed *storage.ClosedError
	if !errors.As(err, &closed) {
		t.Fatalf("revision index read after Close = %v, want storage.ClosedError", err)
	}
}

// TestRecoverFromSnapshot_CloseDetachesHistory: a start-revision watch opened
// after the recovered state machine closed fails closed at once instead of
// starting a replay over the closed store (#2022).
func TestRecoverFromSnapshot_CloseDetachesHistory(t *testing.T) {
	src := openRecoverer(t, recoverFamilies[0].open, &pebble.Options{FS: vfs.NewMem()}, "a", "b")
	want := snapshotOf(t, src)

	hub := watch.NewHub()
	dst := openMVCCWithHub(t, hub, "old")
	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(want), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if err := dst.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A live context: the replay would run to its reads if it were started.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := hub.Watch(ctx, "a", watch.WithStartRevision(1)); !errors.Is(err, watch.ErrStartRevisionUnsupported) {
		t.Fatalf("start-revision watch after Close = %v, want ErrStartRevisionUnsupported", err)
	}
}

// TestRecoverFromSnapshot_FailedRecoveryKeepsHistoryUnavailable checks a
// recovery that fails leaves the hub without history, so a start-revision
// watch fails closed instead of replaying over a cleared store.
func TestRecoverFromSnapshot_FailedRecoveryKeepsHistoryUnavailable(t *testing.T) {
	hub := watch.NewHub()
	dst := openMVCCWithHub(t, hub, "old")

	// A count with no entries after it: the recovery fails reading them,
	// after it has deleted the old data.
	truncated := []byte{1, 0, 0, 0}
	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(truncated), nil); err == nil {
		t.Fatal("RecoverFromSnapshot of a truncated snapshot = nil, want an error")
	}

	// A watch resuming from revision 1 must not report progress past the
	// put of "old" without delivering it: either it is refused, or it
	// replays the event before its progress mark.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	w, err := hub.Watch(ctx, "old", watch.WithStartRevision(1), watch.WithProgressNotify())
	if errors.Is(err, watch.ErrStartRevisionUnsupported) {
		return
	}
	if err != nil {
		t.Fatalf("start-revision watch after a failed recovery = %v", err)
	}
	defer func() { _ = w.Close() }()
	delivered := false
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				if !delivered && w.Err() == nil {
					t.Fatal("watch closed without delivering the put of \"old\" or an error")
				}
				return
			}
			if len(resp.Events) > 0 {
				delivered = true
			}
			if resp.Progress {
				if !delivered {
					t.Fatalf("watch progressed to revision %d without delivering the put of \"old\": history replayed over the cleared store", resp.Revision)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("watch neither replayed nor failed")
		}
	}
}

// An Open whose first read view is refused closes the database its engine
// was built over; the hub must not keep that engine's history replayer.
func TestMVCCOpen_PublishFailureLeavesNoHistory(t *testing.T) {
	var gate quiesce.Gate
	hub := watch.NewHub()
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	s.SetWatchHub(hub)
	openPublishHook = gate.Close
	defer func() { openPublishHook = nil }()
	defer gate.Reopen()
	if _, err := s.Open(context.Background(), "sm", nil); err == nil {
		_ = s.Close(context.Background())
		t.Fatal("Open with its first read view refused succeeded")
	}
	if err := startRevisionWatch(hub, "k"); !errors.Is(err, watch.ErrStartRevisionUnsupported) {
		t.Fatalf("start-revision watch after a failed Open = %v, want %v", err, watch.ErrStartRevisionUnsupported)
	}
}
