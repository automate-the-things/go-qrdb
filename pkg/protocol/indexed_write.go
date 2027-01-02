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

import (
	"strconv"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// ---------------------------------------------------------------------------
// Indexed writes
//
// An indexed write is one complete write command of one key, wrapped to say
// that the key's index entries move in the commit that holds the record.
//
// # Wire format
//
//	[OpIndexedWrite:1][inner command]
//
// The inner command is an ordinary complete command, opcode included. The
// form is a wrapper, not a flag, for OpGuarded's reason: a put's value is the
// unframed rest of its payload, so nothing can follow it.
//
// # What it means
//
// The inner command applies as it does alone, and its result is its own, with
// three rules on every state machine that keeps index entries:
//
//   - The unique indexes whose scope holds the key are checked first. A
//     conflict is answered with AppErrorConflict and nothing is written: no
//     record, no entry, no lease binding. A put-if-absent over a present key
//     and a swap whose expected value differs change nothing, and are
//     answered before this check.
//   - The entries of the value the key held leave, and those of the new value
//     enter, through the apply batch that holds the record. A value that is
//     no JSON object, or lacks the field, adds none; the old ones leave all
//     the same.
//   - A delete removes the entries of its key.
//
// A state machine that refuses the inner command alone refuses it in the
// form, and one that keeps no index entries applies the inner command alone.
// A guard goes around the form: OpGuarded{OpIndexedWrite{put}}.
//
// # Mixed versions
//
// A command without the form applies exactly as it did before the form
// existed, so an existing log replays to the state it committed. A binary
// that predates the opcode refuses it and writes nothing while its peers
// apply the inner write, so the form must not be proposed to a group before
// every member applies it.
// ---------------------------------------------------------------------------

// OpIndexedWrite wraps a write command of one key whose index entries move
// with the record. See the section comment above for the format and the rules.
const OpIndexedWrite byte = 85

// indexedWriteOps are the commands the form accepts. The list is complete from
// the first release that has the opcode: a member that refuses a command its
// peers accept would diverge from them.
var indexedWriteOps = map[byte]struct{}{
	kv.OpPut:          {},
	OpCompareAndSwap:  {},
	OpMVCCPut:         {},
	OpMVCCPutIfAbsent: {},
	OpMVCCDelete:      {},
}

// EncodeIndexedWrite wraps inner, a complete command with its opcode. It
// refuses a command the form does not accept, an empty one, a guard and a
// second wrapper included, with *InvalidCommandError.
func EncodeIndexedWrite(inner []byte) ([]byte, error) {
	if err := validateIndexedWrite(inner); err != nil {
		return nil, err
	}
	size, err := addSizes(headerSize, len(inner))
	if err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	buf[0] = OpIndexedWrite
	copy(buf[headerSize:], inner)
	return buf, nil
}

// DecodeIndexedWrite returns the inner command of an OpIndexedWrite payload
// (the bytes after the opcode), whole and with its opcode. It refuses what
// EncodeIndexedWrite refuses, so the command it returns is never empty and
// never itself a wrapper. The result shares payload's memory.
func DecodeIndexedWrite(payload []byte) ([]byte, error) {
	if err := validateIndexedWrite(payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// validateIndexedWrite reports whether the form accepts inner.
func validateIndexedWrite(inner []byte) error {
	if len(inner) == 0 {
		return &InvalidCommandError{Reason: "indexed write: missing inner command"}
	}
	if _, ok := indexedWriteOps[inner[0]]; !ok {
		return &InvalidCommandError{Reason: "indexed write: inner opcode " + strconv.Itoa(int(inner[0])) + " is not accepted"}
	}
	return nil
}
