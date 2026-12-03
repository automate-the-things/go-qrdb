package store

import (
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestPebbleUpdate_RefusedCommitAfterGateCloseResyncsLogs checks an Update
// whose commit fails after a seal closed the gate restores the log registry
// through its own admission: the update returns its write error, not a
// LogsResyncError, and the next append continues from the committed head
// rather than from the staged one (finding 3, #1868).
func TestPebbleUpdate_RefusedCommitAfterGateCloseResyncsLogs(t *testing.T) {
	var gate quiesce.Gate
	s := NewPebbleStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	n := &logNode{sm: s, next: 1}

	p := enc(t)
	requireNoRefusal(t, n.apply(t,
		p(protocol.EncodeVerifiableLogCreate(storeLog, storeLogDescriptor())),
		p(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("a")})),
	))

	commitFailed := errors.New("commit failed after the gate closed")
	commitPebbleBatch = func(*pebble.Batch) error {
		gate.Close()
		return commitFailed
	}
	_, err := n.update(p(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("b")})))
	commitPebbleBatch = func(b *pebble.Batch) error { return b.Commit(pebble.Sync) }
	gate.Reopen()
	if !errors.Is(err, commitFailed) {
		t.Fatalf("Update with a failed commit = %v, want its write error", err)
	}
	var resync *LogsResyncError
	if errors.As(err, &resync) {
		t.Fatalf("Update with a failed commit = %v: the registry was not restored", err)
	}

	res := n.apply(t, p(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("c")})))
	requireNoRefusal(t, res)
	if res[0].Value != 1 {
		t.Fatalf("next append first index = %d, want 1: the failed Update's append outlived it", res[0].Value)
	}
}

// TestPebbleUpdate_VerifiableLogCheckpointAcrossGateCloseAfterAdmit checks a
// verifiable-log command reads the log table through the reader Update
// admitted: a gate close after the update was admitted does not refuse the
// checkpoint's read, and the checkpoint applies (finding 5, round 9).
func TestPebbleUpdate_VerifiableLogCheckpointAcrossGateCloseAfterAdmit(t *testing.T) {
	var gate quiesce.Gate
	s := NewPebbleStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	n := &logNode{sm: s, next: 1}

	p := enc(t)
	requireNoRefusal(t, n.apply(t,
		p(protocol.EncodeVerifiableLogCreate(storeLog, storeLogDescriptor())),
		p(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("a")})),
	))

	head := n.lookup(t, vlog.HeadRequest{ID: storeLog}).(*vlog.Head)

	// A checkpoint reads the log table for one already recorded at its size.
	updateAdmittedHook = gate.Close
	res, err := n.update(p(protocol.EncodeVerifiableLogCheckpoint(storeLog, 1, head.Root, []byte("signed-1"))))
	updateAdmittedHook = nil
	gate.Reopen()
	if err != nil {
		t.Fatalf("checkpoint admitted before the gate closed = %v; want it applied", err)
	}
	requireNoRefusal(t, res)
}
