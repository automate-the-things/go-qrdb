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
