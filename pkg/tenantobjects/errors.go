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

package tenantobjects

import (
	"errors"
	"strconv"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TenantSealedError refuses a call for a tenant whose store is sealed or
// cannot be reached on this node. It matches tenant.ErrTenantSealed and
// seal.ErrTenantSealed under errors.Is.
type TenantSealedError struct {
	// TenantID is the tenant the call named.
	TenantID string
	// Err is why the tenant's store cannot be used.
	Err error
}

func (e *TenantSealedError) Error() string {
	msg := "tenantobjects: tenant " + strconv.Quote(e.TenantID) + " is sealed or unreachable"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is reports whether target is one of the two sealed-tenant sentinels.
func (e *TenantSealedError) Is(target error) bool {
	return target == tenant.ErrTenantSealed || target == seal.ErrTenantSealed
}

// Unwrap returns the cause.
func (e *TenantSealedError) Unwrap() error { return e.Err }

// objectKeyError refuses an object key that could name something other than
// one object under its tenant's prefix.
type objectKeyError struct {
	key    string
	reason string
}

func (e *objectKeyError) Error() string {
	return "tenantobjects: object key " + strconv.Quote(e.key) + " refused: " + e.reason
}

// errBackendUnnamed refuses a Backend with an empty Name.
var errBackendUnnamed = errors.New("tenantobjects: a backend needs a name")

// UnknownBackendError refuses a call that names a backend the set does not
// have.
type UnknownBackendError struct {
	// Backend is the name the call gave.
	Backend string
}

// Error implements the error interface.
func (e *UnknownBackendError) Error() string {
	return "tenantobjects: unknown backend " + strconv.Quote(e.Backend)
}

// BackendOwnerError refuses a call for one tenant that names a backend of
// another. It does not say whose the backend is.
type BackendOwnerError struct {
	// Backend is the name the call gave.
	Backend string
	// Tenant is the tenant the call was for.
	Tenant string
}

// Error implements the error interface.
func (e *BackendOwnerError) Error() string {
	return "tenantobjects: backend " + strconv.Quote(e.Backend) + " does not belong to tenant " + strconv.Quote(e.Tenant)
}

// duplicateBackendError refuses two backends with one name.
type duplicateBackendError struct {
	Name string
}

// Error implements the error interface.
func (e *duplicateBackendError) Error() string {
	return "tenantobjects: two backends are named " + strconv.Quote(e.Name)
}

// backendError names the backend an error is about.
type backendError struct {
	Name string
	Err  error
}

// Error implements the error interface.
func (e *backendError) Error() string {
	return "tenantobjects: backend " + strconv.Quote(e.Name) + ": " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *backendError) Unwrap() error { return e.Err }

// providerError stands for an error a provider wrote. The provider had the
// credential in hand and a provider added at run time may quote it, so the
// text is only the kind of failure. The cause answers errors.Is and is not
// handed out.
type providerError struct {
	cause error
}

// Error implements the error interface.
func (e *providerError) Error() string {
	switch objcommon.Classify(e.cause) {
	case objcommon.CodeNotFound:
		return "the bucket or path does not exist"
	case objcommon.CodePermissionDenied:
		return "permission denied"
	case objcommon.CodeUnauthenticated:
		return "the credential was refused"
	case objcommon.CodeInvalidArgument:
		return "the provider refused the settings"
	case objcommon.CodeResourceExhausted:
		return "the provider is throttling requests"
	case objcommon.CodeCanceled:
		return "canceled"
	case objcommon.CodeDeadlineExceeded:
		return "timed out"
	default:
		return "the provider failed"
	}
}

// Is reports whether the provider's error matches target.
func (e *providerError) Is(target error) bool { return errors.Is(e.cause, target) }

// openCause returns what may be told of a failed open: go-qrdb's own refusal
// of a credential file, which names the file and never its content, or else a
// providerError.
func openCause(err error) error {
	var file *objstore.CredentialFileError
	if errors.As(err, &file) {
		return file
	}
	return &providerError{cause: err}
}
