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
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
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
