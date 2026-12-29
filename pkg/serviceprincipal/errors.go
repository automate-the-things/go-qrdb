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

// ErrStoreNotAtomic is returned when the backing store cannot swap a record
// in one step, or write a record and its name in one batch.
var ErrStoreNotAtomic = errors.New("serviceprincipal: store must implement kvstore.AtomicKVStore and kvstore.MultiGuardedBatchKVStore")

// AuditRequiredError is returned by every verb of a store that WithAudit was
// given no logger for. Nothing was read or written.
type AuditRequiredError struct{}

func (e *AuditRequiredError) Error() string {
	return "serviceprincipal: every verb is audited and this node has no audit logger"
}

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

	// unsettled is the principal of a write that may stand despite Err; nil
	// when nothing was written.
	unsettled *ServicePrincipal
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
