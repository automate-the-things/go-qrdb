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

package tenantobjects

import "strconv"

// StreamTooLongError reports a stream longer than one content key may seal.
type StreamTooLongError struct {
	// MaxBytes is the longest stream that is accepted.
	MaxBytes uint64
}

func (e *StreamTooLongError) Error() string {
	return "tenantobjects: stream is longer than " + strconv.FormatUint(e.MaxBytes, 10) + " bytes"
}

// SealFormatError reports a sealed stream that is malformed, cut short,
// altered, or sealed for something other than what it is opened as.
type SealFormatError struct {
	// Reason says what is wrong with the stream.
	Reason string
	// Err is the cause, or nil.
	Err error
}

func (e *SealFormatError) Error() string {
	if e.Err != nil {
		return "tenantobjects: sealed stream refused: " + e.Reason + ": " + e.Err.Error()
	}
	return "tenantobjects: sealed stream refused: " + e.Reason
}

func (e *SealFormatError) Unwrap() error { return e.Err }
