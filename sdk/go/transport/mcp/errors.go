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

package mcp

import "time"

// initializeError is returned when MCP protocol initialization fails.
type initializeError struct {
	Err error
}

// Error returns a human-readable description.
func (e *initializeError) Error() string {
	return "mcp transport: initialization failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *initializeError) Unwrap() error {
	return e.Err
}

// toolCallError is returned when an MCP tool call fails.
type toolCallError struct {
	Tool string
	Err  error
}

// Error returns a human-readable description.
func (e *toolCallError) Error() string {
	return "mcp transport: tool " + e.Tool + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *toolCallError) Unwrap() error {
	return e.Err
}

// toolResultError is returned when an MCP tool reports an error in its result.
type toolResultError struct {
	Tool    string
	Message string
}

// Error returns a human-readable description.
func (e *toolResultError) Error() string {
	return "mcp transport: tool " + e.Tool + " returned error: " + e.Message
}

// inexactSecondsError is returned for a retention duration or resolution the
// MCP tool, which takes whole seconds, cannot carry exactly.
type inexactSecondsError struct {
	Field string
	Value time.Duration
}

// Error returns a human-readable description.
func (e *inexactSecondsError) Error() string {
	return "mcp transport: retention " + e.Field + " " + e.Value.String() + " is not a non-negative whole number of seconds"
}

// jsonDecodeError is returned when JSON response parsing fails.
type jsonDecodeError struct {
	Err error
}

// Error returns a human-readable description.
func (e *jsonDecodeError) Error() string {
	return "mcp transport: JSON decode failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *jsonDecodeError) Unwrap() error {
	return e.Err
}

// valueDecodeError is returned when a tool result's base64-encoded value
// field (RFC 4648) cannot be decoded.
type valueDecodeError struct {
	Err error
}

// Error returns a human-readable description.
func (e *valueDecodeError) Error() string {
	return "mcp transport: value base64 decode failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *valueDecodeError) Unwrap() error {
	return e.Err
}

// noContentError is returned when a tool result has no content.
type noContentError struct {
	Tool string
}

// Error returns a human-readable description.
func (e *noContentError) Error() string {
	return "mcp transport: tool " + e.Tool + " returned no content"
}

// unexpectedContentTypeError is returned when a tool result contains
// non-text content.
type unexpectedContentTypeError struct {
	Tool string
}

// Error returns a human-readable description.
func (e *unexpectedContentTypeError) Error() string {
	return "mcp transport: tool " + e.Tool + " returned unexpected content type"
}

// jsonEncodeError is returned when JSON request encoding fails.
type jsonEncodeError struct {
	Err error
}

// Error returns a human-readable description.
func (e *jsonEncodeError) Error() string {
	return "mcp transport: JSON encode failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *jsonEncodeError) Unwrap() error {
	return e.Err
}

// nilRequestError is returned when a transport method is called with a nil
// request struct.
type nilRequestError struct {
	Method string
}

// Error returns a human-readable description.
func (e *nilRequestError) Error() string {
	return "mcp transport: " + e.Method + ": nil request"
}
