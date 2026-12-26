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
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// batchOpSupported reports whether the batch handlers in this package can
// execute op. It is the single definition of that set, so the pre-flight check
// below and each handleBatch dispatch cannot drift apart — a divergence would
// silently reintroduce the partial-write hole validateBatchOps exists to close.
// TestBatchValidationMatchesDispatch pins the two together over every opcode.
func batchOpSupported(op byte) bool {
	switch op {
	// The KV opcodes, and the MVCC opcodes pkg/service's batch and transaction
	// encoders emit (encodeServiceOp). Both spellings mean a plain put or
	// delete of the state machine's own keyspace here; refusing the MVCC pair
	// refused every service batch on every sm_type but the default
	// (go-qrdb#136).
	case kv.OpPut, kv.OpDelete, protocol.OpMVCCPut, protocol.OpMVCCDelete:
		return true
	default:
		return false
	}
}

// validateBatchOps rejects a batch naming an operation these state machines
// cannot execute, BEFORE any of it is applied.
//
// The batch handlers walk their operations applying each in turn, so without
// this they refuse only on REACHING the unknown one, having already written
// every operation before it and delivered its watch notifications. While such
// a refusal reached Raft as an Apply error that was the lesser of two problems
// — the shard was poisoned anyway. Now that an unrecognised opcode is an
// application-level refusal the shard survives (go-qrdb#129), a partial write
// would become a lie the caller acts on: told the batch was refused, with half
// of it committed.
//
// A batch is atomic or it is nothing, so an opcode this state machine does not
// implement refuses the whole batch and mutates nothing.
func validateBatchOps(ops []protocol.DecodedOp) error {
	for _, op := range ops {
		if !batchOpSupported(op.Type) {
			return &InvalidOpcodeError{Op: op.Type}
		}
	}
	return nil
}
