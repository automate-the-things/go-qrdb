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

// ErrStoreNotAtomic is returned when the backing store cannot claim a name or
// swap a record in one step.
var ErrStoreNotAtomic = errors.New("serviceprincipal: store must implement kvstore.AtomicKVStore")

// ErrNoSecretStore is returned when the tenant has no credential store that
// keeps a client credential's secret.
var ErrNoSecretStore = errors.New("serviceprincipal: no credential store holds client credentials here")

// ErrNoRoleAuthorizer is returned when a role binding reaches the store with
// nothing to decide whether its caller may make it.
var ErrNoRoleAuthorizer = errors.New("serviceprincipal: nothing decides who may bind a role here")

// ManagedError is returned when anyone but its creator changes the roles of a
// managed service principal.
type ManagedError struct {
	ID string
}

func (e *ManagedError) Error() string {
	return "serviceprincipal: only the creator of " + strconv.Quote(e.ID) + " changes its roles"
}

// CreatorRequiredError is returned when the creator of a managed service
// principal is neither a user account nor a service principal's login.
type CreatorRequiredError struct{}

func (e *CreatorRequiredError) Error() string {
	return "serviceprincipal: a managed service principal is created by a user account or a service principal"
}

// RoleNotBoundError is returned when the principal does not hold the role.
type RoleNotBoundError struct {
	RoleID      string
	PrincipalID string
}

func (e *RoleNotBoundError) Error() string {
	return "serviceprincipal: " + strconv.Quote(e.PrincipalID) + " does not hold role " + strconv.Quote(e.RoleID)
}

// CertificateBoundError is returned when a service principal of the tenant is
// already bound to the certificate of this name and issuer.
type CertificateBoundError struct {
	Name   string
	Issuer string
}

func (e *CertificateBoundError) Error() string {
	return "serviceprincipal: certificate " + strconv.Quote(e.Name) + " of issuer " + strconv.Quote(e.Issuer) + " is bound already"
}

// CredentialNotFoundError is returned when the principal holds no credential
// of the identifier.
type CredentialNotFoundError struct {
	ID          string
	PrincipalID string
}

func (e *CredentialNotFoundError) Error() string {
	return "serviceprincipal: " + strconv.Quote(e.PrincipalID) + " has no credential " + strconv.Quote(e.ID)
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
