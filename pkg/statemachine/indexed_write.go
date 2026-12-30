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
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// This file holds every implementation of protocol.OpIndexedWrite in this
// package, together, for the reason guarded_write.go gives for OpGuarded.
//
// The form asks a state machine to keep the secondary-index entries of the
// written key in step with its value. The state machines here keep no index,
// so the form is its inner command, dispatched at the revision the outer
// entry was given. An inner command that is not in the handler table is
// refused as it is alone; a malformed payload is a decode failure.

// applyIndexedWrite is the body every state machine's OpIndexedWrite handler
// shares; handlers is the state machine's dispatch table.
func applyIndexedWrite(payload []byte, revision uint64, handlers map[byte]updateHandler) (sm.Result, error) {
	inner, err := protocol.DecodeIndexedWrite(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: err.Error()}
	}
	handler, ok := handlers[inner[0]]
	if !ok {
		return sm.Result{}, &InvalidOpcodeError{Op: inner[0]}
	}
	return handler(inner[1:], revision)
}

// handleIndexedWrite applies an OpIndexedWrite entry.
func (k *KVStateMachine) handleIndexedWrite(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexedWrite(payload, revision, k.handlers)
}

// handleIndexedWrite applies an OpIndexedWrite entry.
func (r *RegularStateMachine) handleIndexedWrite(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexedWrite(payload, revision, r.handlers)
}

// handleIndexedWrite applies an OpIndexedWrite entry.
func (f *FastStateMachine) handleIndexedWrite(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexedWrite(payload, revision, f.handlers)
}
