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

package service

import (
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
)

// SignCSRThrottledError is returned by CeremonySignCSR while the node's
// SO PIN check is locked out after repeated failures
// (pin.SOPINLockedError); the presented PIN was not checked. It unwraps
// to pin.ErrPINLocked, the PIN-lockout condition every transport answers as
// 429 / RESOURCE_EXHAUSTED, and REST sets Retry-After from RetryAfter.
type SignCSRThrottledError struct {
	// RetryAfter is the minimum wait before the next call is admitted.
	RetryAfter time.Duration
}

// Error implements the error interface.
func (e *SignCSRThrottledError) Error() string {
	return "service: ceremony sign-csr throttled after repeated SO PIN attempts; retry after " + e.RetryAfter.String()
}

// Unwrap returns pin.ErrPINLocked.
func (e *SignCSRThrottledError) Unwrap() error { return pin.ErrPINLocked }
