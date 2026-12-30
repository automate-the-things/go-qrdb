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

package rbac

import "github.com/jeremyhahn/go-qrdb/pkg/auth"

// PermissionDeniedError provides detailed information about a denied
// authorization check. It wraps auth.ErrUnauthorized so that callers
// using errors.Is can match the sentinel.
type PermissionDeniedError struct {
	Resource string
	Action   string
	Subject  string
	// Reason provides additional context for the denial (e.g., SO deny-list).
	// Empty when the denial is a plain permission miss.
	Reason string
	// Cause is a typed refusal behind the denial (for example
	// *auth.SORoleConflictError under strict separation of duties), kept in
	// the chain so errors.As and the transports' refusal classification see
	// it. Nil for a plain permission miss.
	Cause error
}

// Error returns a human-readable description of the denied permission.
// When Reason is non-empty it is appended after the standard message.
func (e *PermissionDeniedError) Error() string {
	msg := "qrdb/auth/rbac: permission denied: " +
		e.Subject + " cannot " + e.Action + " on " + e.Resource
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

// Unwrap returns auth.ErrUnauthorized, so errors.Is works with the sentinel,
// and Cause when set, so errors.As reaches the typed refusal.
func (e *PermissionDeniedError) Unwrap() []error {
	if e.Cause == nil {
		return []error{auth.ErrUnauthorized}
	}
	return []error{auth.ErrUnauthorized, e.Cause}
}

// ResolveError is returned when the role service fails to resolve
// permissions for the given roles.
type ResolveError struct {
	Err error
}

// Error returns a human-readable description of the resolution failure.
func (e *ResolveError) Error() string {
	msg := "qrdb/auth/rbac: failed to resolve permissions"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *ResolveError) Unwrap() error { return e.Err }
