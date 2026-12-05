package store

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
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
