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

package statemachine

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestStateMachines_RefuseCompactionAsUnknownOpcode: MVCC compaction is the
// MVCC engine's (pkg/engine), which owns the per-prefix floors and refuses a
// read below them. No state machine in this package compacts, even with an
// MVCCStore attached -- MVCCStore has no Compact -- so each refuses the
// compaction opcodes -- the compaction and the compaction-state record alike
// -- exactly as it refuses any verb it was not built with: an application
// error naming the opcode, never an error returned to Raft and never a silent
// success.
func TestStateMachines_RefuseCompactionAsUnknownOpcode(t *testing.T) {
	commands := map[byte][]byte{
		protocol.OpMVCCCompactPrefix: mustEncode(protocol.EncodeMVCCCompactPrefix([]byte("acme/app/"), 5)),
		protocol.OpMVCCCompactNode:   mustEncode(protocol.EncodeMVCCCompactNode(5)),
		protocol.OpMVCCCompactKeep:   append([]byte{protocol.OpMVCCCompactKeep}, mustEncode(protocol.EncodeMVCCCompactNode(5))...),
		protocol.OpCompactionState: mustEncode(protocol.EncodeCompactionState(protocol.CompactionStateCommand{
			Kind: protocol.CompactionStateClear, Scope: "acme/app/",
		})),
	}
	for op, cmd := range commands {
		refusesOpcode(t, op, cmd)
	}
}

// refusesOpcode asserts every state machine in this package refuses cmd,
// whose opcode is op, as an unknown opcode.
func refusesOpcode(t *testing.T, op byte, cmd []byte) {
	t.Helper()
	apply := map[string]func(t *testing.T) (sm.Result, error){
		"regular": func(t *testing.T) (sm.Result, error) {
			return regularApplyCmd(t, newRegularWithMVCC(&mockMVCCStore{}), cmd)
		},
		"fast": func(t *testing.T) (sm.Result, error) {
			fsm, _ := newTestFSMWithMVCC(&mockMVCCStore{})
			results := make([]sm.Result, 1)
			err := fsm.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, results)
			return results[0], err
		},
		"kv": func(t *testing.T) (sm.Result, error) {
			k := newTestKVSM(WithKVMVCCStore(&kvMockMVCCStore{}))
			results := make([]sm.Result, 1)
			err := k.Update([]sm.Entry{{Cmd: cmd}}, results)
			return results[0], err
		},
	}
	for name, run := range apply {
		t.Run(name, func(t *testing.T) {
			result, err := run(t)
			assertOpcodeRefused(t, err, result)
			assertRefusalNamesOpcode(t, result, op)
		})
	}
}
