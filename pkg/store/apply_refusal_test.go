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
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// This file is UNCONSTRAINED so its helper is a superset of every caller's
// constraint. It holds the go-qrdb#520 assertions for the Pebble state
// machine: an opcode it has no handler for must be ANSWERED, never returned to
// Raft, because a halted Apply costs the shard every subsequent linearizable
// read.

// assertRefusedNotHalted asserts an Update refused an entry the way Raft can
// survive: nil error, and the refusal readable in the result payload as a
// capability error.
func assertRefusedNotHalted(t *testing.T, updateErr error, result sm.Result, wantSubstr string) {
	t.Helper()
	if updateErr != nil {
		t.Fatalf("Update returned %v; a refusal must not halt Apply (go-qrdb#520)", updateErr)
	}
	msg, kind, ok := protocol.DecodeAppErrorKind(result.Data)
	if !ok {
		t.Fatalf("result payload %q carries no encoded application error", result.Data)
	}
	if kind != protocol.AppErrorCapability {
		t.Errorf("refusal %q encoded WITHOUT the capability marker", msg)
	}
	if !strings.Contains(msg, wantSubstr) {
		t.Errorf("encoded refusal = %q, want it to contain %q", msg, wantSubstr)
	}
}

// TestPebbleStateMachineRefusesUnknownOpcodeWithoutHalting pins the refusal
// path directly.
func TestPebbleStateMachineRefusesUnknownOpcodeWithoutHalting(t *testing.T) {
	s := openStore(t)
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: []byte{0xFE, 0x00}}}, results)

	assertRefusedNotHalted(t, err, results[0], "unknown op code")
}

// TestPebbleStateMachineRefusesCompactionStateWithoutHalting: the pebble KV
// state machine keeps no MVCC history and so no compaction table; the
// compaction-state command is refused like any verb it does not have.
func TestPebbleStateMachineRefusesCompactionStateWithoutHalting(t *testing.T) {
	s := openStore(t)
	cmd, err := protocol.EncodeCompactionState(protocol.CompactionStateCommand{
		Kind: protocol.CompactionStateClear, Scope: "acme/app/",
	})
	if err != nil {
		t.Fatalf("EncodeCompactionState: %v", err)
	}
	results := make([]sm.Result, 1)
	uerr := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, results)

	assertRefusedNotHalted(t, uerr, results[0], "unknown op code")
}

// TestPebbleStateMachineKeepsServingAfterARefusal is PROBE-B's shape without
// Raft: a refused entry must not cost the entries applied after it, nor the
// reads that follow.
func TestPebbleStateMachineKeepsServingAfterARefusal(t *testing.T) {
	s := openStore(t)
	put, err := kv.EncodePut([]byte("after"), []byte("value"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}

	results := make([]sm.Result, 2)
	if err := s.Update(context.Background(), []sm.Entry{
		{Index: 1, Cmd: []byte{0xFE, 0x00}},
		{Index: 2, Cmd: put},
	}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	got, err := s.Lookup(context.Background(), []byte("after"))
	if err != nil {
		t.Fatalf("Lookup after a refused entry: %v", err)
	}
	if b, ok := got.([]byte); !ok || string(b) != "value" {
		t.Fatalf("Lookup after a refused entry = %v, want \"value\"", got)
	}
}

// TestPebbleStateMachineEmptyKeyRoundTrip pins that a record stored under the
// zero-length key reads back through Lookup and BytesLookup, and survives a
// snapshot round trip (Codex round 9 finding 11, #1804).
func TestPebbleStateMachineEmptyKeyRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := openStore(t)
	put, err := kv.EncodePut([]byte{}, []byte("empty-key-value"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	results := make([]sm.Result, 1)
	if err := s.Update(ctx, []sm.Entry{{Index: 1, Cmd: put}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}

	check := func(t *testing.T, st *PebbleStateMachine, label string) {
		t.Helper()
		got, err := st.Lookup(ctx, []byte{})
		if err != nil {
			t.Fatalf("%s Lookup(empty key): %v", label, err)
		}
		if b, ok := got.([]byte); !ok || string(b) != "empty-key-value" {
			t.Fatalf("%s Lookup(empty key) = %v, want \"empty-key-value\"", label, got)
		}
		b, err := st.BytesLookup([]byte{})
		if err != nil {
			t.Fatalf("%s BytesLookup(empty key): %v", label, err)
		}
		if string(b) != "empty-key-value" {
			t.Fatalf("%s BytesLookup(empty key) = %q, want \"empty-key-value\"", label, b)
		}
	}
	check(t, s, "source")

	snapCtx, err := s.PrepareSnapshot()
	if err != nil {
		t.Fatalf("PrepareSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := s.SaveSnapshot(ctx, snapCtx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	dst := openStore(t)
	if err := dst.RecoverFromSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	check(t, dst, "recovered")
}

// TestPebbleStateMachineStillHaltsOnAFault is the half of the contract that
// must not be lost: an error that does not declare itself an absent capability
// halts Apply, so a replica that has actually diverged stops instead of
// serving wrong data.
func TestPebbleStateMachineStillHaltsOnAFault(t *testing.T) {
	s := openStore(t)
	results := make([]sm.Result, 1)

	// An empty command is malformed input to the decoder, not a verb this
	// state machine lacks.
	err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: nil}}, results)
	if err == nil {
		t.Fatal("Update returned nil for a malformed entry; a fault must halt Apply")
	}
	if _, ok := protocol.AsCapabilityError(err); ok {
		t.Fatalf("malformed entry %v classified as an absent capability", err)
	}
}
