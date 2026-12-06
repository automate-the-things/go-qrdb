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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// openGatedMVCC opens an MVCC state machine over a file system whose barrier
// has gate, with one audit event appended to tenant acme's verifiable log.
func openGatedMVCC(t *testing.T, gate *quiesce.Gate) *MVCCStateMachine {
	t.Helper()
	s := NewMVCCStateMachine(&pebble.Options{FS: &heldWALFS{FS: vfs.NewMem(), gate: gate}})
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	body, err := json.Marshal(auditEvent("acme"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := mustEncode(protocol.EncodeVerifiableLogAuditAppend(vlog.AuditLogID("acme"), [][]byte{body}))
	applyMVCCEntries(t, s, []sm.Entry{{Index: 1, Cmd: cmd}})
	return s
}

// TestMVCCStateMachine_VlogLookupReadsAdmitted proves the verifiable-log
// handler on the MVCC state machine reads through the lookup's admission: a
// vlog read admitted before the gate closes finishes in the drain, and one
// issued after the gate closes is refused with a *SealedError (#1804).
func TestMVCCStateMachine_VlogLookupReadsAdmitted(t *testing.T) {
	var gate quiesce.Gate
	defer gate.Reopen()
	s := openGatedMVCC(t, &gate)
	req := vlog.HeadRequest{ID: vlog.AuditLogID("acme")}

	var closed bool
	mvccLookupAdmittedHook = func() {
		closed = true
		gate.Close()
	}
	t.Cleanup(func() { mvccLookupAdmittedHook = nil })

	res, err := s.Lookup(context.Background(), req)
	if !closed {
		t.Fatal("Lookup never reached the admitted hook")
	}
	if err != nil {
		t.Fatalf("vlog Lookup admitted before the close = %v; want it to finish in the drain", err)
	}
	if _, ok := res.(*vlog.Head); !ok {
		t.Fatalf("vlog Lookup result = %T, want *vlog.Head", res)
	}
	if err := gate.Drain(10 * time.Second); err != nil {
		t.Fatalf("Drain after the admitted lookup finished: %v", err)
	}

	mvccLookupAdmittedHook = nil
	var sealed *pebbleStorage.SealedError
	if _, err := s.Lookup(context.Background(), req); !errors.As(err, &sealed) {
		t.Fatalf("vlog Lookup after the close = %v; want a *SealedError", err)
	}
}

// TestMVCCStateMachine_InMemoryLookupRefusedAfterGateClose proves a lookup
// the MVCC engine answers from memory, without a storage read, is refused
// once the gate closes, with the *SealedError the store path returns (#1804).
func TestMVCCStateMachine_InMemoryLookupRefusedAfterGateClose(t *testing.T) {
	var gate quiesce.Gate
	defer gate.Reopen()
	s := openGatedMVCC(t, &gate)

	queries := []struct {
		name  string
		query interface{}
	}{
		{"MVCCRevisionQuery", service.MVCCRevisionQuery{}},
		{"IndexListRequest", service.IndexListRequest{}},
	}
	for _, q := range queries {
		if _, err := s.Lookup(context.Background(), q.query); err != nil {
			t.Fatalf("%s before the close: %v", q.name, err)
		}
	}
	gate.Close()
	for _, q := range queries {
		var sealed *pebbleStorage.SealedError
		if _, err := s.Lookup(context.Background(), q.query); !errors.As(err, &sealed) {
			t.Errorf("%s after the close = %v; want a *SealedError", q.name, err)
		}
	}
}
