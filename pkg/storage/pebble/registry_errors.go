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

package pebble

import "fmt"

// EmptyTenantIDError is returned when a registry method is called with
// an empty tenant id.
type EmptyTenantIDError struct{}

// Error implements the error interface.
func (e *EmptyTenantIDError) Error() string {
	return "qrdb/storage/pebble: tenant id must not be empty"
}

// EmptyPathError is returned when Open is called with an empty path.
type EmptyPathError struct{}

// Error implements the error interface.
func (e *EmptyPathError) Error() string {
	return "qrdb/storage/pebble: per-tenant path must not be empty"
}

// RegistryClosedError is returned by Open after CloseAll has been
// invoked. The registry is single-cycle: once shut down it cannot be
// re-used.
type RegistryClosedError struct{}

// Error implements the error interface.
func (e *RegistryClosedError) Error() string {
	return "qrdb/storage/pebble: per-tenant registry is closed"
}

// TenantPathConflictError is returned when Open is called twice for
// the same tenant id but with different on-disk paths. This indicates
// either a programming error or an attempted live migration; both
// require explicit Close + re-Open.
type TenantPathConflictError struct {
	TenantID      string
	ExistingPath  string
	RequestedPath string
}

// Error implements the error interface.
func (e *TenantPathConflictError) Error() string {
	return fmt.Sprintf(
		"qrdb/storage/pebble: tenant %q already opened at %q, refused to re-open at %q",
		e.TenantID, e.ExistingPath, e.RequestedPath)
}

// NotRegisteredError is returned by Get when the tenant id has not
// been registered (or has been closed and removed).
type NotRegisteredError struct {
	TenantID string
}

// Error implements the error interface.
func (e *NotRegisteredError) Error() string {
	return fmt.Sprintf("qrdb/storage/pebble: tenant %q is not registered", e.TenantID)
}

// OpenError wraps an underlying Pebble open failure with the tenant
// id and path that triggered it.
type OpenError struct {
	TenantID string
	Path     string
	Err      error
}

// Error implements the error interface.
func (e *OpenError) Error() string {
	return fmt.Sprintf("qrdb/storage/pebble: open tenant %q at %q: %v",
		e.TenantID, e.Path, e.Err)
}

// Unwrap returns the underlying error.
func (e *OpenError) Unwrap() error { return e.Err }

// CloseError wraps an underlying Pebble close failure with the tenant
// id and path that triggered it.
type CloseError struct {
	TenantID string
	Path     string
	Err      error
}

// Error implements the error interface.
func (e *CloseError) Error() string {
	return fmt.Sprintf("qrdb/storage/pebble: close tenant %q at %q: %v",
		e.TenantID, e.Path, e.Err)
}

// Unwrap returns the underlying error.
func (e *CloseError) Unwrap() error { return e.Err }
