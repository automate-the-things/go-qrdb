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

package messaging

// DeltaNilInputError represents an error when nil input is provided.
type DeltaNilInputError struct {
	Parameter string
}

// Error implements the error interface.
func (e *DeltaNilInputError) Error() string {
	return "delta computation requires non-nil " + e.Parameter
}

// DeltaTypeMismatchError represents an error when types do not match.
type DeltaTypeMismatchError struct {
	OldType string
	NewType string
	Path    string
}

// Error implements the error interface.
func (e *DeltaTypeMismatchError) Error() string {
	if e.Path != "" {
		return "type mismatch at " + e.Path + ": " + e.OldType + " vs " + e.NewType
	}
	return "type mismatch: " + e.OldType + " vs " + e.NewType
}

// DeltaMaxDepthExceededError represents an error when recursion depth is exceeded.
type DeltaMaxDepthExceededError struct {
	MaxDepth int
	Path     string
}

// Error implements the error interface.
func (e *DeltaMaxDepthExceededError) Error() string {
	return "max recursion depth exceeded at " + e.Path
}

// DeltaDeserializationError represents a deserialization failure.
type DeltaDeserializationError struct {
	Cause string
}

// Error implements the error interface.
func (e *DeltaDeserializationError) Error() string {
	return "failed to deserialize delta input: " + e.Cause
}

// DeltaDiffError represents a failure in the Diffable interface.
type DeltaDiffError struct {
	Cause string
}

// Error implements the error interface.
func (e *DeltaDiffError) Error() string {
	return "diffable interface failed: " + e.Cause
}
