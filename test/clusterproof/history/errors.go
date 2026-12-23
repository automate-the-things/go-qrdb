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

//go:build clusterproof

package history

import "strconv"

// InvalidOpError is a record that breaks the history format.
type InvalidOpError struct {
	ID     uint64
	Reason string
}

func (e *InvalidOpError) Error() string {
	return "history: op " + strconv.FormatUint(e.ID, 10) + ": " + e.Reason
}

// DecodeError is a line of a serialised history that could not be read.
// Line is 1-based, or 0 when the reader itself failed.
type DecodeError struct {
	Line int
	Err  error
}

func (e *DecodeError) Error() string {
	if e.Line == 0 {
		return "history: read: " + e.Err.Error()
	}
	return "history: line " + strconv.Itoa(e.Line) + ": " + e.Err.Error()
}

func (e *DecodeError) Unwrap() error { return e.Err }

// EncodeError is a record that could not be written.
type EncodeError struct {
	ID  uint64
	Err error
}

func (e *EncodeError) Error() string {
	return "history: encode op " + strconv.FormatUint(e.ID, 10) + ": " + e.Err.Error()
}

func (e *EncodeError) Unwrap() error { return e.Err }
