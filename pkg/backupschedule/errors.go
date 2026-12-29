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

package backupschedule

import (
	"strconv"
	"time"
)

// gridError reports a setting NewGrid refuses.
type gridError struct {
	field string
	value time.Duration
}

// Error returns a human-readable description.
func (e *gridError) Error() string {
	return "backupschedule: grid " + e.field + " " + e.value.String() + " is out of range"
}

// runError reports a run whose field cannot be stored, or a stored record
// whose field cannot be right.
type runError struct {
	field string
	value string
}

// Error returns a human-readable description.
func (e *runError) Error() string {
	return "backupschedule: run record has an invalid " + e.field + " " + strconv.Quote(e.value)
}

// storeError reports a store operation that failed. It unwraps to the cause,
// so a store without guarded writes still matches
// kvstore.ErrAtomicWriteUnsupported.
type storeError struct {
	op  string
	err error
}

// Error returns a human-readable description.
func (e *storeError) Error() string {
	return "backupschedule: " + e.op + ": " + e.err.Error()
}

// Unwrap returns the cause.
func (e *storeError) Unwrap() error { return e.err }
