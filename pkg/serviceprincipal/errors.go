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

package serviceprincipal

import (
	"errors"
	"strconv"
)

// ErrStoreNotAtomic is returned when the backing store cannot swap a record,
// or write a record or a marker together with its name, in one step.
var ErrStoreNotAtomic = errors.New("serviceprincipal: store must implement kvstore.AtomicKVStore and kvstore.MultiGuardedBatchKVStore")

// NotFoundError is returned when the caller's tenant holds no service
// principal of the identifier or name. A principal of another tenant is
// reported the same way.
type NotFoundError struct {
	// Ref is the identifier or name asked for.
	Ref string
}

func (e *NotFoundError) Error() string {
	return "serviceprincipal: not found: " + strconv.Quote(e.Ref)
}

// DeletedError is returned when a verb other than a read by identifier meets a
// deleted service principal: a change of it, or a read by a name whose last
// holder was deleted. It unwraps to a NotFoundError.
type DeletedError struct {
	// ID is the deleted principal's identifier.
	ID string
	// Name is the name it had.
	Name string
}

func (e *DeletedError) Error() string {
	return "serviceprincipal: " + strconv.Quote(e.ID) + " (" + strconv.Quote(e.Name) + ") is deleted"
}

// Unwrap reports a deleted principal as not found.
func (e *DeletedError) Unwrap() error { return &NotFoundError{Ref: e.ID} }

// NameTakenError is returned when a service principal of the tenant already
// holds the name.
type NameTakenError struct {
	Name     string
	TenantID string
}

func (e *NameTakenError) Error() string {
	return "serviceprincipal: name " + strconv.Quote(e.Name) + " is taken in tenant " + strconv.Quote(e.TenantID)
}

// ConflictError is returned when concurrent writes kept changing the record
// under this one. Nothing was written.
type ConflictError struct {
	ID string
}

func (e *ConflictError) Error() string {
	return "serviceprincipal: concurrent change of " + strconv.Quote(e.ID)
}

// ValidationError is returned when a request field is not usable.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string {
	return "serviceprincipal: invalid " + e.Field + ": " + e.Reason
}

// StoreError wraps a failure of the backing store with the operation and the
// step that failed.
type StoreError struct {
	Op     string
	Detail string
	Err    error
}

func (e *StoreError) Error() string {
	msg := "serviceprincipal: " + e.Op + ": " + e.Detail
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the backing store's error.
func (e *StoreError) Unwrap() error { return e.Err }
