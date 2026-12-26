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

package sdk

import (
	"github.com/jeremyhahn/go-qrdb/pkg/validation"
)

// ---------------------------------------------------------------------------
// Validation constraint vocabulary
// ---------------------------------------------------------------------------

// ValidationConstraint enumerates the specific validation rule that was
// violated. (Aliases pkg/validation.Constraint; prefixed to avoid an overly
// generic name in the flat SDK namespace.)
type ValidationConstraint = validation.Constraint

// Validation constraint values re-exported from pkg/validation.
const (
	// ValidationConstraintEmpty indicates the value was empty.
	ValidationConstraintEmpty = validation.ConstraintEmpty
	// ValidationConstraintNullByte indicates the value contains a null byte.
	ValidationConstraintNullByte = validation.ConstraintNullByte
	// ValidationConstraintTooLong indicates the value exceeds the maximum length.
	ValidationConstraintTooLong = validation.ConstraintTooLong
	// ValidationConstraintAbsolutePath indicates the value is an absolute filesystem path.
	ValidationConstraintAbsolutePath = validation.ConstraintAbsolutePath
	// ValidationConstraintPathTraversal indicates the value contains a path traversal sequence.
	ValidationConstraintPathTraversal = validation.ConstraintPathTraversal
	// ValidationConstraintControlChars indicates the value contains control characters.
	ValidationConstraintControlChars = validation.ConstraintControlChars
	// ValidationConstraintInvalidChars indicates the value contains disallowed characters.
	ValidationConstraintInvalidChars = validation.ConstraintInvalidChars
	// ValidationConstraintInvalidFormat indicates the value does not match the required format.
	ValidationConstraintInvalidFormat = validation.ConstraintInvalidFormat
	// ValidationConstraintInvalidKeyType indicates the key type is not recognized.
	ValidationConstraintInvalidKeyType = validation.ConstraintInvalidKeyType
	// ValidationConstraintInvalidAlgorithm indicates the algorithm is not recognized.
	ValidationConstraintInvalidAlgorithm = validation.ConstraintInvalidAlgorithm
)

// ---------------------------------------------------------------------------
// Validation error type
// ---------------------------------------------------------------------------

// ValidationError is the base validation error carrying the field name, the
// violated constraint, and optional detail. Domain error types embed it so
// errors.As with a **ValidationError target matches any embedding wrapper.
// (Aliases pkg/validation.ErrValidation; named ValidationError to avoid
// colliding with the database error sentinel ErrValidation re-exported in
// types_errors.go, which is a distinct classification value.)
type ValidationError = validation.ErrValidation

// NewValidationError creates a ValidationError for the given field and
// constraint with optional detail.
var NewValidationError = validation.NewErrValidation

// ---------------------------------------------------------------------------
// Sanitization helpers
// ---------------------------------------------------------------------------

// SanitizeForLog sanitizes a string for safe logging (prevents log injection).
var SanitizeForLog = validation.SanitizeForLog
