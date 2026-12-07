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
	"context"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// A gate closing between an MVCC commit and its publication does not refuse
// the read view the commit needs: the batch is durable, and the update's
// admission holds the drain until it is published.
func TestMVCCUpdate_GateClosingAfterTheCommitStillPublishes(t *testing.T) {
	var gate quiesce.Gate
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	cmd, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	hit := false
	updateCommittedHook = func() {
		hit = true
		gate.Close()
	}
	defer func() { updateCommittedHook = nil }()
	defer gate.Reopen()
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update with the gate closed after its commit: %v", err)
	}
	if !hit {
		t.Fatal("Update did not reach the committed hook")
	}
	if v := s.view.Load(); v == nil || v.rev < 1 {
		t.Fatalf("published view after the update = %+v; want revision >= 1", v)
	}
}

// A gate that closes after Update admits and stages its batch, but before
// the batch commits, does not refuse the commit: the batch writes under the
// update's admission, so the entry applies and lastApplied advances with it.
func TestMVCCUpdate_GateClosingBeforeTheCommitStillCommits(t *testing.T) {
	var gate quiesce.Gate
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	cmd, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	hit := false
	commitStagedHook = func() error {
		hit = true
		gate.Close()
		return nil
	}
	defer func() { commitStagedHook = nil }()
	defer gate.Reopen()
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update with the gate closed before its commit: %v", err)
	}
	if !hit {
		t.Fatal("Update did not reach the staged hook")
	}
	gate.Reopen()
	if got, err := s.readLastApplied(); err != nil || got != 1 {
		t.Fatalf("lastApplied after the update = %d, %v; want 1", got, err)
	}
	if v := s.view.Load(); v == nil || v.rev < 1 {
		t.Fatalf("published view after the update = %+v; want revision >= 1", v)
	}
}

// An Open whose first read view is refused closes the seal watch it
// attached, so its quiesce lease does not outlive the failed Open.
func TestMVCCOpen_PublishFailureClosesTheSealWatch(t *testing.T) {
	var gate quiesce.Gate
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	openPublishHook = gate.Close
	defer func() { openPublishHook = nil }()
	defer gate.Reopen()
	if _, err := s.Open(context.Background(), "sm", nil); err == nil {
		_ = s.Close(context.Background())
		t.Fatal("Open with its first read view refused succeeded")
	}
	// The storage's Close closed the watch: its lease is unregistered, so
	// the watch admits nothing even with the gate open again.
	gate.Reopen()
	if s.seals == nil {
		t.Fatal("failed Open attached no seal watch")
	}
	if adm, err := s.seals.Admit(); err == nil {
		adm.Done()
		t.Fatal("failed Open left its seal watch's quiesce lease registered")
	}
}
