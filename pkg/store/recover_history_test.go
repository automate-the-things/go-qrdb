package store

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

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

// TestRecoverFromSnapshot_FailedRecoveryReattachesHistory checks a recovery
// that fails gives the hub its history back once its admission is done.
func TestRecoverFromSnapshot_FailedRecoveryReattachesHistory(t *testing.T) {
	hub := watch.NewHub()
	dst := openMVCCWithHub(t, hub, "old")

	// A count with no entries after it: the recovery fails reading them.
	truncated := []byte{1, 0, 0, 0}
	if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(truncated), nil); err == nil {
		t.Fatal("RecoverFromSnapshot of a truncated snapshot = nil, want an error")
	}
	if err := startRevisionWatch(hub, "old"); err != nil {
		t.Fatalf("start-revision watch after a failed recovery = %v, want nil", err)
	}
}
