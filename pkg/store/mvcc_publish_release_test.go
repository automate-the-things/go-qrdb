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
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestMVCCUpdate_PublishedViewAnswersThePublicCheckOnceUnlocked: the view an
// Update publishes after the gate closed does not serve reads on the
// writer's admission once the publication lock is released.
func TestMVCCUpdate_PublishedViewAnswersThePublicCheckOnceUnlocked(t *testing.T) {
	var gate quiesce.Gate
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: &gate}})
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	defer gate.Reopen()
	cmd, err := protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	updateCommittedHook = gate.Close
	defer func() { updateCommittedHook = nil }()
	var lookupErr error
	hit := false
	updateUnlockedHook = func(m *MVCCStateMachine) {
		hit = true
		_, lookupErr = m.Lookup(context.Background(), service.MVCCRangeQuery{Start: []byte("k"), End: []byte("l")})
	}
	defer func() { updateUnlockedHook = nil }()
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update with the gate closed after its commit: %v", err)
	}
	if !hit {
		t.Fatal("Update never reached the unlocked hook")
	}
	var sealed *pebbleStorage.SealedError
	if !errors.As(lookupErr, &sealed) {
		t.Fatalf("Lookup after Update released its lock with the gate closed = %v; want a *SealedError", lookupErr)
	}
}
