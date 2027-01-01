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

// Package tenantseal marks the refusal of a sealed tenant that its own caller
// may be told the reason of. The refusal of a sealed tenant looks the same as
// any other unavailable answer unless the caller's own certificate names that
// tenant; only then does a transport put the TENANT_SEALED reason beside it.
package tenantseal

import (
	"context"
	"errors"
)

// certTenantKey is the context key of the tenant the caller's certificate names.
type certTenantKey struct{}

// WithCertificateTenant binds the tenant named by the certificate the caller
// authenticated with. An empty tenantID says that no certificate names one,
// and replaces a tenant bound before.
func WithCertificateTenant(ctx context.Context, tenantID string) context.Context {
	return context.WithValue(ctx, certTenantKey{}, tenantID)
}

// callerError is a sealed-tenant refusal whose caller is of that tenant. Its
// text, and what it matches, are those of the error it holds.
type callerError struct{ err error }

// Error returns the text of the refusal itself.
func (e *callerError) Error() string { return e.err.Error() }

// Unwrap returns the refusal itself.
func (e *callerError) Unwrap() error { return e.err }

// ForCaller returns err, the refusal of the sealed tenant tenantID, marked
// when the certificate bound to ctx names that tenant, and unchanged for every
// other caller.
func ForCaller(ctx context.Context, tenantID string, err error) error {
	if err == nil || tenantID == "" {
		return err
	}
	if named, ok := ctx.Value(certTenantKey{}).(string); !ok || named != tenantID {
		return err
	}
	return &callerError{err: err}
}

// sealedError is a refusal given because the barrier of tenantID, or its
// cluster seal record, was read and is sealed. Its text, and what it matches,
// are those of the error it holds.
type sealedError struct {
	tenantID string
	err      error
}

// Error returns the text of the refusal itself.
func (e *sealedError) Error() string { return e.err.Error() }

// Unwrap returns the refusal itself.
func (e *sealedError) Unwrap() error { return e.err }

// Sealed returns err, the refusal of a request for the tenant tenantID whose
// barrier, or cluster seal record, was read and is sealed, for a caller that
// Resolve serves. By itself it tells nobody the reason: it is for code that
// refuses without knowing who asks.
func Sealed(tenantID string, err error) error {
	if err == nil || tenantID == "" {
		return err
	}
	return &sealedError{tenantID: tenantID, err: err}
}

// Resolve returns the service resolve gives for (tenantID, db). A refusal that
// Sealed made is marked for the caller of ctx, as ForCaller does; every other
// outcome is returned unchanged.
func Resolve[T any](ctx context.Context, resolve func(tenantID, db string) (T, error), tenantID, db string) (T, error) {
	svc, err := resolve(tenantID, db)
	if sealed, ok := errors.AsType[*sealedError](err); ok {
		err = ForCaller(ctx, sealed.tenantID, err)
	}
	return svc, err
}

// Told reports whether err is a sealed-tenant refusal its caller may be told
// the reason of.
func Told(err error) bool {
	_, ok := errors.AsType[*callerError](err)
	return ok
}
