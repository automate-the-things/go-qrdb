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
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// evalPebbleCompare evaluates one compare against the store and fails the
// test on a read error, for the compare tests whose reads cannot fault.
func evalPebbleCompare(t *testing.T, s *PebbleStateMachine, batch *pebble.Batch, dc protocol.DecodedCompare) bool {
	t.Helper()
	holds, err := pebbleEvaluateCompare(s, batch, dc)
	if err != nil {
		t.Fatalf("pebbleEvaluateCompare(%q): %v", dc.Key, err)
	}
	return holds
}

// A transaction whose absence guard cannot READ its key must refuse with the
// read fault, not take the guard as held: reading the fault as "absent" let
// the guard pass on an occupied claim and write over its holder, and because
// the fault is local to one replica the group would diverge on one log.
func TestPebbleStateMachine_Transaction_CompareReadFaultRefuses(t *testing.T) {
	s, armed := newReadFaultPebbleSM(t)
	ctx := context.Background()

	if err := s.Update(ctx, []sm.Entry{
		baseKVPutIfAbsentEntry(t, 1, []byte("claim"), []byte("acme")),
	}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := s.db.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// The guard: the claim is absent (version 0).
	compare := mustEncode(protocol.EncodeCompare([]byte("claim"),
		protocol.CompareTargetVersion, 0, nil, 0, 0, 0))
	steal := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("claim"), []byte("globex"), nil, 0))
	cmd := mustEncode(protocol.EncodeTransaction([][]byte{compare}, [][]byte{steal}, nil))

	armed.Store(true)
	err := s.Update(ctx, []sm.Entry{{Index: 2, Cmd: cmd}}, make([]sm.Result, 1))
	armed.Store(false)

	if !errors.Is(err, errorfs.ErrInjected) {
		t.Fatalf("Update = %v, want the compare's read fault propagated", err)
	}
	got, closer, gerr := s.db.Get([]byte("claim"))
	if gerr != nil {
		t.Fatalf("Get after the failed compare read: %v", gerr)
	}
	value := string(got)
	_ = closer.Close()
	if value != "acme" {
		t.Fatalf("value = %q, want the holder's %q", value, "acme")
	}
}
