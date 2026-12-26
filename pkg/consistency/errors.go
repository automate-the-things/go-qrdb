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

package consistency

import "strconv"

// UnknownLevelError is returned when an unrecognized consistency level
// string is provided.
type UnknownLevelError struct {
	Level string
}

func (e *UnknownLevelError) Error() string {
	return "unknown consistency level: " + e.Level + " (valid: strong, linearizable, lease_read, eventual)"
}

// InvalidLevelError is returned when a consistency level value is out
// of the valid range.
type InvalidLevelError struct {
	Level Level
}

func (e *InvalidLevelError) Error() string {
	return "invalid consistency level: " + e.Level.String()
}

// InvalidTimeoutError is returned when a negative timeout is provided
// in read options.
type InvalidTimeoutError struct {
	Timeout int64
}

func (e *InvalidTimeoutError) Error() string {
	return "timeout must be non-negative, got: " + strconv.FormatInt(e.Timeout, 10)
}
