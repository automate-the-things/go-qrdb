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

package sdk

import (
	"context"
	"errors"
	"net"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TenantCredentialNotFoundError is returned by
// RemoteTenantStoreResolver.Resolve when the credential source has no
// certificate for the tenant. Nothing was dialed.
type TenantCredentialNotFoundError struct {
	// TenantID is the tenant that has no credential.
	TenantID string
}

// Error returns a human-readable description.
func (e *TenantCredentialNotFoundError) Error() string {
	return "sdk: no credential for tenant " + e.TenantID
}

// TenantCredentialMismatchError is returned by
// RemoteTenantStoreResolver.Resolve when the credential given for a tenant is
// not one of that tenant's own: its certificate names another tenant or none,
// or it is a delegation certificate. Nothing was dialed. It is also returned
// when the server answers for another tenant than the one asked for, which a
// Dial that did not use its TLS configuration leads to.
type TenantCredentialMismatchError struct {
	// TenantID is the tenant whose store was asked for.
	TenantID string
	// CertificateTenantID is the tenant the credential belongs to, empty when
	// it names none.
	CertificateTenantID string
	// Err is why the certificate was refused when the two tenants do not say
	// it, and nil otherwise.
	Err error
}

// Error returns a human-readable description.
func (e *TenantCredentialMismatchError) Error() string {
	msg := "sdk: the credential for tenant " + e.TenantID
	if e.CertificateTenantID == "" {
		msg += " names no tenant"
	} else {
		msg += " is one of tenant " + e.CertificateTenantID
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the reason the certificate was refused.
func (e *TenantCredentialMismatchError) Unwrap() error { return e.Err }

// TenantStoreUnreachableError is returned when a tenant's store cannot be
// reached: no connection could be made, a request was never sent, or the node
// that answered is sealed as a whole. It matches ErrTenantStoreSealed, as the
// hosted resolver's answer for a home that cannot be reached does, and nothing
// was written. A request whose answer was lost is not reported with it.
type TenantStoreUnreachableError struct {
	// TenantID is the tenant whose store was asked for.
	TenantID string
	// Err is the cause.
	Err error
}

// Error returns a human-readable description.
func (e *TenantStoreUnreachableError) Error() string {
	return "sdk: the store of tenant " + e.TenantID + " is unreachable: " + e.Err.Error()
}

// Unwrap returns ErrTenantStoreSealed and the cause.
func (e *TenantStoreUnreachableError) Unwrap() []error {
	return []error{ErrTenantStoreSealed, e.Err}
}

// tenantStoreOpenError names the tenant beside a refusal that does not.
type tenantStoreOpenError struct {
	tenantID string
	err      error
}

// Error returns a human-readable description.
func (e *tenantStoreOpenError) Error() string {
	return "sdk: open the store of tenant " + e.tenantID + ": " + e.err.Error()
}

// Unwrap returns the refusal.
func (e *tenantStoreOpenError) Unwrap() error { return e.err }

// tenantStoreClosedError is the end of an operation that was in progress when
// its resolver was closed. Whether a write was applied is not known. It does not
// match context.Canceled: the caller canceled nothing.
type tenantStoreClosedError struct {
	tenantID string
	err      error
}

// Error returns a human-readable description.
func (e *tenantStoreClosedError) Error() string {
	return "sdk: the resolver was closed during a call to the store of tenant " + e.tenantID + ": " + e.err.Error()
}

// Unwrap returns *ClientClosedError.
func (e *tenantStoreClosedError) Unwrap() error { return &ClientClosedError{} }

// emptyCertificateError is the refusal of a credential that holds no
// certificate.
type emptyCertificateError struct{}

// Error returns a human-readable description.
func (e *emptyCertificateError) Error() string { return "it holds no certificate" }

// delegationCredentialError is the refusal of a delegation certificate as a
// tenant's credential.
type delegationCredentialError struct{ err error }

// Error returns a human-readable description.
func (e *delegationCredentialError) Error() string {
	const msg = "it is a delegation certificate"
	if e.err != nil {
		return msg + ": " + e.err.Error()
	}
	return msg
}

// Unwrap returns the error of a delegation that could not be read.
func (e *delegationCredentialError) Unwrap() error { return e.err }

// nilTenantTransportError is the refusal of a Dial that returned neither a
// transport nor an error.
type nilTenantTransportError struct{}

// Error returns a human-readable description.
func (e *nilTenantTransportError) Error() string { return "Dial returned no transport" }

// requestNotSent reports whether err says that a request never left the
// client, so that it cannot have changed anything. An error that leaves this
// open, a lost answer among them, is not one.
//
// Each transport says it in its own way. A gRPC or Unix socket call without a
// connection holds *transport.ConnectionError. A REST or MCP request that
// could not dial holds the *net.OpError of the dial: net/http sends a request
// again, and so dials again, only when nothing of it was written. A QUIC call
// whose stream was never opened holds the error of its connection and no
// *transport.RequestError, which every failure after that has.
func requestNotSent(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	if _, ok := errors.AsType[*transport.ConnectionError](err); ok {
		return true
	}
	if op, ok := errors.AsType[*net.OpError](err); ok && op.Op == "dial" {
		return true
	}
	if _, ok := errors.AsType[*transport.RequestError](err); ok {
		return false
	}
	return errors.Is(err, net.ErrClosed) || errors.Is(err, context.DeadlineExceeded)
}

// serverRefusal returns the refusal in err that holds the reason the server
// gave, or err when there is none. A transport may hold that refusal inside an
// error of its own that has no reason, and transport.IsTenantSealed reads the
// outer one.
func serverRefusal(err error) error {
	inner, ok := errors.AsType[*transport.RequestError](err)
	for ok {
		if inner.Reason != "" {
			return inner
		}
		inner, ok = errors.AsType[*transport.RequestError](inner.Err)
	}
	return err
}

// tenantStoreError returns err, the outcome of a request to tenantID's store,
// as a TenantStoreResolver answers it. It matches ErrTenantStoreSealed when the
// server refused because the tenant or the whole node is sealed, and when the
// request was never sent. Any other error is returned unchanged.
func tenantStoreError(tenantID string, err error) error {
	if err == nil || errors.Is(err, ErrTenantStoreSealed) {
		return err
	}
	if transport.IsBarrierSealed(err) || requestNotSent(err) {
		return &TenantStoreUnreachableError{TenantID: tenantID, Err: err}
	}
	return storeError(err)
}
