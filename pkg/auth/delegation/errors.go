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

package delegation

import "time"

// GrantError reports a grant field that is not well formed.
type GrantError struct {
	// Field names the offending field: tenant, principal or scope.
	Field string
	// Reason says what is wrong with it.
	Reason string
}

// Error implements error.
func (e *GrantError) Error() string {
	return "delegation: " + e.Field + ": " + e.Reason
}

// ExtensionError reports a delegation extension that cannot be encoded or
// is not a well-formed, critical DelegationGrant.
type ExtensionError struct {
	// Reason says what is wrong.
	Reason string
	// Err is the underlying cause, when there is one.
	Err error
}

// Error implements error.
func (e *ExtensionError) Error() string {
	msg := "delegation: extension: " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying cause.
func (e *ExtensionError) Unwrap() error { return e.Err }

// LifetimeError reports a delegation certificate valid for longer than
// MaxLifetime.
type LifetimeError struct {
	// Lifetime is the certificate's NotAfter minus its NotBefore.
	Lifetime time.Duration
}

// Error implements error.
func (e *LifetimeError) Error() string {
	return "delegation: certificate lifetime " + e.Lifetime.String() + " exceeds " + MaxLifetime.String()
}
