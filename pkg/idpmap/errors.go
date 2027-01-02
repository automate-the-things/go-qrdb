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

package idpmap

import (
	"errors"
	"fmt"
)

// ErrStoreNotAtomic is returned when the backing kvstore cannot write a
// mapping and its index keys in one step (kvstore.MultiGuardedBatchKVStore).
var ErrStoreNotAtomic = errors.New("idpmap: kvstore does not support an atomic batch")

// MappingNotFoundError is returned when the tenant has no mapping with the
// ID. A mapping of another tenant is reported as not found.
type MappingNotFoundError struct {
	ID       string
	TenantID string
}

// Error returns a human-readable description of the error.
func (e *MappingNotFoundError) Error() string {
	return fmt.Sprintf("identity provider mapping %q not found in tenant %q", e.ID, e.TenantID)
}

// MappingExistsError is returned when the tenant already has a mapping with
// the same provider, claim, value, prefix flag and role.
type MappingExistsError struct {
	TenantID string
	Provider string
	Claim    string
	Value    string
	Prefix   bool
	RoleID   string
}

// Error returns a human-readable description of the error.
func (e *MappingExistsError) Error() string {
	kind := "value"
	if e.Prefix {
		kind = "prefix"
	}
	return fmt.Sprintf("provider %q of tenant %q already maps claim %q %s %q to role %q",
		e.Provider, e.TenantID, e.Claim, kind, e.Value, e.RoleID)
}

// RoleNotInTenantError is returned when a mapping would name a role that is
// not a live role of the tenant: one that is missing, is being deleted or
// belongs to another tenant.
type RoleNotInTenantError struct {
	RoleID   string
	TenantID string
}

// Error returns a human-readable description of the error.
func (e *RoleNotInTenantError) Error() string {
	return fmt.Sprintf("role %q is not a role of tenant %q", e.RoleID, e.TenantID)
}

// MappingLimitError is returned by a create that would give a provider more
// than MaxMappingsPerProvider mappings.
type MappingLimitError struct {
	TenantID string
	Provider string
	Limit    int
}

// Error returns a human-readable description of the error.
func (e *MappingLimitError) Error() string {
	return fmt.Sprintf("provider %q of tenant %q has the maximum of %d mappings", e.Provider, e.TenantID, e.Limit)
}

// ValidationError is returned when a request fails validation.
type ValidationError struct {
	Field  string
	Reason string
}

// Error returns a human-readable description of the error.
func (e *ValidationError) Error() string {
	return fmt.Sprintf("idpmap: invalid %s: %s", e.Field, e.Reason)
}

// StoreError wraps a failure of the backing kvstore or of the role lookup.
type StoreError struct {
	Op     string
	Detail string
	Err    error
}

// Error returns a human-readable description of the error.
func (e *StoreError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("idpmap store %s: %s: %v", e.Op, e.Detail, e.Err)
	}
	return fmt.Sprintf("idpmap store %s: %s", e.Op, e.Detail)
}

// Unwrap returns the underlying error.
func (e *StoreError) Unwrap() error { return e.Err }
