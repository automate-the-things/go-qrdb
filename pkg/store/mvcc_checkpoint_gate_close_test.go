// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestMVCCStateMachine_UpdateVerifiableLogCheckpointAcrossGateClose: an
// MVCC Update carrying a verifiable-log checkpoint that was admitted before
// the seal gate closed still records the checkpoint with its entry. The
// checkpoint reads the log table (for a checkpoint already recorded at its
// size) while it stages, and the batch commits after the gate has closed:
// both go through the update's admitted view, so the gate close neither
// refuses the checkpoint nor lets lastApplied move past a checkpoint that
// was never recorded. After a reopen, lastApplied covers the checkpoint's
// entry and the log holds the checkpoint at its size.
func TestMVCCStateMachine_UpdateVerifiableLogCheckpointAcrossGateClose(t *testing.T) {
	var gate quiesce.Gate
	fs := &heldWALFS{FS: vfs.NewMem(), gate: &gate}
	open := func() *MVCCStateMachine {
		t.Helper()
		s := NewMVCCStateMachine(&pebble.Options{FS: fs})
		s.SetLogs(vlog.NewChain())
		if _, err := s.Open(context.Background(), "sm", nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	s := open()
	update := func(index uint64, cmd []byte) (sm.Result, error) {
		results := make([]sm.Result, 1)
		err := s.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results)
		return results[0], err
	}
	for i, cmd := range [][]byte{
		mustEncode(protocol.EncodeVerifiableLogCreate(storeLog, storeLogDescriptor())),
		mustEncode(protocol.EncodeVerifiableLogAppend(storeLog, [][]byte{[]byte("a")})),
	} {
		res, err := update(uint64(i+1), cmd)
		if err != nil {
			t.Fatalf("Update %d: %v", i+1, err)
		}
		if msg, ok := protocol.DecodeAppError(res.Data); ok {
			t.Fatalf("command %d refused: %s", i+1, msg)
		}
	}
	headRes, err := s.Lookup(context.Background(), vlog.HeadRequest{ID: storeLog})
	if err != nil {
		t.Fatalf("head: %v", err)
	}
	head, ok := headRes.(*vlog.Head)
	if !ok {
		t.Fatalf("head = %T; want *vlog.Head", headRes)
	}

	// The gate closes once the update holds its admission: before the
	// checkpoint reads the log table and before its batch commits.
	admitted, staged := false, false
	t.Cleanup(func() { mvccUpdateAdmittedHook, commitStagedHook = nil, nil })
	mvccUpdateAdmittedHook = func() {
		admitted = true
		gate.Close()
	}
	commitStagedHook = func() error {
		staged = true
		return nil
	}
	defer func() {
		mvccUpdateAdmittedHook = nil
		commitStagedHook = nil
	}()
	defer gate.Reopen()
	signed := []byte("signed-1")
	res, err := update(3, mustEncode(protocol.EncodeVerifiableLogCheckpoint(storeLog, 1, head.Root, signed)))
	mvccUpdateAdmittedHook = nil
	commitStagedHook = nil
	if !admitted {
		t.Fatal("checkpoint Update never reached the admitted hook")
	}
	if err != nil {
		t.Fatalf("checkpoint admitted before the gate closed = %v; want it committed", err)
	}
	if !staged {
		t.Fatal("checkpoint Update never reached its commit")
	}
	if msg, ok := protocol.DecodeAppError(res.Data); ok {
		t.Fatalf("checkpoint admitted before the gate closed refused: %s", msg)
	}
	if err := gate.Drain(10 * time.Second); err != nil {
		t.Fatalf("Drain after the checkpoint Update finished: %v", err)
	}
	gate.Reopen()

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	applied, err := s.readLastApplied()
	if err != nil || applied != 3 {
		t.Fatalf("lastApplied after reopen = %d, %v; want 3, the checkpoint's entry", applied, err)
	}
	got, err := vlog.ReadCheckpoint(s.storage, storeLog, 1)
	if err != nil {
		t.Fatalf("checkpoint at size 1 after reopen: %v", err)
	}
	if !bytes.Equal(got, signed) {
		t.Fatalf("checkpoint at size 1 after reopen = %q; want %q, recorded with the entry lastApplied covers", got, signed)
	}
}
