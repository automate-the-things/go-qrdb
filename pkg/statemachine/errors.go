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
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// InvalidOpcodeError and ServiceNotConfiguredError are the two absent-capability
// refusals this package raises. Both declare themselves to the Apply classifier
// by implementing protocol.CapabilityError; the assertions below are what fail
// at compile time if a Capability method is ever dropped, rather than at a
// halted shard (go-qrdb#520).
var (
	_ protocol.CapabilityError = (*InvalidOpcodeError)(nil)
	_ protocol.CapabilityError = (*ServiceNotConfiguredError)(nil)
)

// InvalidOpcodeError is returned when the state machine receives an entry
// with an unrecognized operation code.
type InvalidOpcodeError struct {
	Op byte
}

// Error returns a human-readable description of the unknown op code.
func (e *InvalidOpcodeError) Error() string {
	return "statemachine: unknown opcode: " + strconv.Itoa(int(e.Op))
}

// Capability names the absent verb, declaring this an application-level
// refusal rather than a fault. See protocol.CapabilityError.
func (e *InvalidOpcodeError) Capability() string {
	return "opcode " + strconv.Itoa(int(e.Op))
}

// IncompleteDataError is returned when a command payload is truncated
// or missing required fields.
type IncompleteDataError struct {
	Reason string
}

// Error returns a human-readable description of the data deficiency.
func (e *IncompleteDataError) Error() string {
	return "statemachine: incomplete data: " + e.Reason
}

// SnapshotError is returned when a snapshot save or recovery operation fails.
type SnapshotError struct {
	Op    string
	Inner error
}

// Error returns a human-readable description of the snapshot failure.
func (e *SnapshotError) Error() string {
	return "statemachine: snapshot " + e.Op + ": " + e.Inner.Error()
}

// Unwrap returns the underlying error for errors.Is/As support.
func (e *SnapshotError) Unwrap() error {
	return e.Inner
}

// StorageError is returned when the backing storage layer returns an error.
type StorageError struct {
	Op    string
	Inner error
}

// Error returns a human-readable description of the storage failure.
func (e *StorageError) Error() string {
	return "statemachine: storage " + e.Op + ": " + e.Inner.Error()
}

// Unwrap returns the underlying error for errors.Is/As support.
func (e *StorageError) Unwrap() error {
	return e.Inner
}

// ServiceNotConfiguredError is returned when a handler is invoked for a
// service subsystem (e.g. lease, index) that has not been wired into the
// state machine via its corresponding Option.
type ServiceNotConfiguredError struct {
	Service string
}

// Error returns a human-readable description of the missing service.
func (e *ServiceNotConfiguredError) Error() string {
	return "statemachine: " + e.Service + " not configured"
}

// Capability names the unwired subsystem, declaring this an application-level
// refusal rather than a fault. See protocol.CapabilityError.
func (e *ServiceNotConfiguredError) Capability() string {
	return e.Service
}

// InvalidKeyError refuses a write or compare naming a key no client may use:
// an empty key, which no storage backend can hold, or a key the state machine
// reserves for its own bookkeeping. Every replica detects it identically, so
// it is a refusal on the request's merits (protocol.RefusalError), encoded
// into the result rather than halting Apply.
type InvalidKeyError struct {
	Op     string
	Reason string
}

// Error returns a human-readable description of the refused key.
func (e *InvalidKeyError) Error() string {
	return "statemachine: " + e.Op + ": invalid key: " + e.Reason
}

// Refusal declares the error a refusal of the request, not a fault. See
// protocol.RefusalError.
func (e *InvalidKeyError) Refusal() string {
	return "invalid key"
}
