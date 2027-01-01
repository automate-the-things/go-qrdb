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
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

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

// An MVCC Update whose commit fails after the gate closed restores the
// log registry through the reader it was admitted with, so the restore is
// not refused and the failed append does not outlive the Update; an Update
// refused at admission staged nothing and returns the refusal unrestored.
func TestMVCCUpdate_FailedCommitAfterGateCloseResyncsLogs(t *testing.T) {
	var gate quiesce.Gate
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	index := uint64(0)
	update := func(cmd []byte) ([]sm.Result, error) {
		index++
		results := make([]sm.Result, 1)
		return results, s.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results)
	}
	for _, cmd := range [][]byte{
		mustEncode(protocol.EncodeVerifiableLogCreate(storeLog, storeLogDescriptor())),
		mustEncode(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("a")})),
	} {
		res, err := update(cmd)
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		if msg, ok := protocol.DecodeAppError(res[0].Data); ok {
			t.Fatalf("command refused: %s", msg)
		}
	}

	commitFailed := errors.New("commit failed after the gate closed")
	commitStagedHook = func() error {
		gate.Close()
		return commitFailed
	}
	_, err := update(mustEncode(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("b")})))
	commitStagedHook = nil
	var resync *LogsResyncError
	if !errors.Is(err, commitFailed) || errors.As(err, &resync) {
		gate.Reopen()
		t.Fatalf("Update with a failed commit = %v, want its write error with the registry restored", err)
	}

	// The gate is still closed: an Update refused at admission returns the
	// refusal, not a resync failure.
	index--
	_, err = update(mustEncode(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("b")})))
	gate.Reopen()
	var werr *WriteError
	if !errors.As(err, &werr) || errors.As(err, &resync) {
		t.Fatalf("Update refused at admission = %v, want its write error without a resync", err)
	}

	index--
	res, err := update(mustEncode(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("c")})))
	if err != nil {
		t.Fatalf("Update after reopen: %v", err)
	}
	if msg, ok := protocol.DecodeAppError(res[0].Data); ok {
		t.Fatalf("append refused: %s", msg)
	}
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
