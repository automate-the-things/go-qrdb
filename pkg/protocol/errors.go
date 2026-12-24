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

package protocol

import "strconv"

// InvalidCommandError is returned when a wire protocol message cannot
// be decoded due to malformed or truncated data.
type InvalidCommandError struct {
	Reason string
}

// Error returns a human-readable description of the decoding failure.
func (e *InvalidCommandError) Error() string {
	return "protocol: invalid command: " + e.Reason
}

// UnknownOpError is returned when a wire protocol message contains an
// unrecognized operation code.
type UnknownOpError struct {
	Op byte
}

// Error returns a human-readable description of the unknown op code.
func (e *UnknownOpError) Error() string {
	return "protocol: unknown op code: " + strconv.Itoa(int(e.Op))
}

// Capability names the absent verb, declaring this an application-level
// refusal rather than a fault so an unrecognised opcode is answered instead of
// halting the state machine that received it. See CapabilityError.
func (e *UnknownOpError) Capability() string {
	return "opcode " + strconv.Itoa(int(e.Op))
}

// UnknownOpError is an absent capability, not a fault.
var _ CapabilityError = (*UnknownOpError)(nil)
