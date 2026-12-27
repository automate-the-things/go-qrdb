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

package group

import (
	"errors"
	"fmt"
)

// ErrStoreNotAtomic is returned when the backing kvstore cannot claim a
// group name atomically (kvstore.AtomicKVStore).
var ErrStoreNotAtomic = errors.New("group: kvstore does not support atomic operations")

// GroupNotFoundError is returned when a group cannot be found, by ID or by
// name. A group of another tenant is reported as not found.
type GroupNotFoundError struct {
	ID       string
	Name     string
	TenantID string
}

// Error returns a human-readable description of the error.
func (e *GroupNotFoundError) Error() string {
	if e.Name != "" {
		return fmt.Sprintf("group %q not found in tenant %q", e.Name, e.TenantID)
	}
	return fmt.Sprintf("group %q not found", e.ID)
}

// GroupConflictError reports that a group record changed between the read
// an update was judged against and its commit; the update wrote nothing and
// may be retried.
type GroupConflictError struct {
	ID string
}

// Error returns a human-readable description of the error.
func (e *GroupConflictError) Error() string {
	return fmt.Sprintf("group: %s changed concurrently; retry", e.ID)
}

// ClaimLapsedError is returned by ReleaseClaim when the group's record no
// longer carries the claim: its lease lapsed before the change it guarded
// committed, so the change was not serialized with the group's role set.
type ClaimLapsedError struct {
	ID string
}

// Error returns a human-readable description of the error.
func (e *ClaimLapsedError) Error() string {
	return fmt.Sprintf("group: %s: the member claim lapsed before the change it guarded committed; retry", e.ID)
}

// GroupNameTakenError is returned when a group name is already in use within
// the tenant.
type GroupNameTakenError struct {
	Name     string
	TenantID string
}

// Error returns a human-readable description of the error.
func (e *GroupNameTakenError) Error() string {
	return fmt.Sprintf("group name %q already exists in tenant %q", e.Name, e.TenantID)
}

// RoleNotInTenantError is returned when a group would carry a role that does
// not resolve in the group's own tenant: a group may carry only roles of its
// own tenant.
type RoleNotInTenantError struct {
	RoleID   string
	TenantID string
}

// Error returns a human-readable description of the error.
func (e *RoleNotInTenantError) Error() string {
	return fmt.Sprintf("role %q is not a role of tenant %q", e.RoleID, e.TenantID)
}

// ValidationError is returned when a request fails validation.
type ValidationError struct {
	Field  string
	Reason string
}

// Error returns a human-readable description of the error.
func (e *ValidationError) Error() string {
	return fmt.Sprintf("group: invalid %s: %s", e.Field, e.Reason)
}

// MemberNotUserError is returned when what is named as a member of a group is
// not a user account. A service principal's record id is one such name.
type MemberNotUserError struct {
	ID string
}

// Error returns a human-readable description of the error.
func (e *MemberNotUserError) Error() string {
	return fmt.Sprintf("group: %q is not a user account's id: only a user account joins a group", e.ID)
}

// StoreError wraps a failure of the backing kvstore.
type StoreError struct {
	Op     string
	Detail string
	Err    error
}

// Error returns a human-readable description of the error.
func (e *StoreError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("group store %s: %s: %v", e.Op, e.Detail, e.Err)
	}
	return fmt.Sprintf("group store %s: %s", e.Op, e.Detail)
}

// Unwrap returns the underlying error.
func (e *StoreError) Unwrap() error { return e.Err }
