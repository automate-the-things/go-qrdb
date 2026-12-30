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

package wire

import "strconv"

// MethodTooLongError is returned when a method name exceeds MaxMethodLen.
type MethodTooLongError struct {
	Length int
	Max    int
}

// Error returns a human-readable description.
func (e *MethodTooLongError) Error() string {
	return "wire: method name length " + strconv.Itoa(e.Length) + " exceeds maximum " + strconv.Itoa(e.Max)
}

// DatabaseTooLongError is returned when a database scope name exceeds
// MaxDatabaseLen.
type DatabaseTooLongError struct {
	Length int
	Max    int
}

// Error returns a human-readable description.
func (e *DatabaseTooLongError) Error() string {
	return "wire: database name length " + strconv.Itoa(e.Length) + " exceeds maximum " + strconv.Itoa(e.Max)
}

// PayloadTooLargeError is returned when a payload exceeds MaxPayloadSize.
type PayloadTooLargeError struct {
	Size int
	Max  int
}

// Error returns a human-readable description.
func (e *PayloadTooLargeError) Error() string {
	return "wire: payload size " + strconv.Itoa(e.Size) + " exceeds maximum " + strconv.Itoa(e.Max)
}

// ReadError is returned when reading from the wire fails.
type ReadError struct {
	Err error
}

// Error returns a human-readable description.
func (e *ReadError) Error() string {
	return "wire: read error: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *ReadError) Unwrap() error {
	return e.Err
}

// WriteError is returned when writing to the wire fails.
type WriteError struct {
	Err error
}

// Error returns a human-readable description.
func (e *WriteError) Error() string {
	return "wire: write error: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *WriteError) Unwrap() error {
	return e.Err
}

// PayloadEncodeError is returned when an error frame's body cannot be
// encoded.
type PayloadEncodeError struct {
	Err error
}

// Error returns a human-readable description.
func (e *PayloadEncodeError) Error() string {
	return "wire: error payload encode failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *PayloadEncodeError) Unwrap() error {
	return e.Err
}

// PayloadDecodeError is returned when an error frame's body is not a
// well-formed google.rpc.Status.
type PayloadDecodeError struct {
	Err error
}

// Error returns a human-readable description.
func (e *PayloadDecodeError) Error() string {
	return "wire: error payload decode failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *PayloadDecodeError) Unwrap() error {
	return e.Err
}
