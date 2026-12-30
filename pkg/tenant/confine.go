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

package tenant

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CallerTenant returns the tenant the caller in ctx belongs to: the
// authenticated identity's tenant when ctx carries an identity, and otherwise
// the tenant bound to ctx (FromContext). The result is normalized, so a
// caller with no tenant binding is the system tenant.
//
// The identity wins because it is what the caller IS. On the network
// transports the authentication middleware binds both from the same value, so
// they agree; the embedded transport has no middleware, and a context there
// may carry an identity without a bound tenant.
func CallerTenant(ctx context.Context) string {
	if id := auth.IdentityFromContext(ctx); id != nil {
		return tenantid.Normalize(id.TenantID)
	}
	return FromContext(ctx)
}

// Confine returns the tenant an operation must act on when the request may
// name one: the caller's own tenant (CallerTenant), always. An empty
// requested tenant means the caller's own. A requested tenant that is not the
// caller's is refused with *CrossTenantDeniedError, for EVERY caller.
//
// Unlike EffectiveTenant there is no system-tenant lift: the system tenant is
// confined to its own tenant exactly as every other tenant is. op names the
// attempted operation for the error message (e.g. "query audit events").
//
// A service principal acting in a tenant that is not its own is refused too,
// whatever it requests: the call was authorized against the tenant bound to
// ctx, and that says nothing about the principal's own tenant, which is the
// one the operation would act on.
func Confine(ctx context.Context, requested, op string) (string, error) {
	caller := CallerTenant(ctx)
	if acting := FromContext(ctx); acting != caller && auth.IsServicePrincipal(auth.IdentityFromContext(ctx)) {
		return "", &CrossTenantDeniedError{
			IdentityTenantID:  caller,
			RequestedTenantID: acting,
			Op:                op,
		}
	}
	if requested != "" && tenantid.Normalize(requested) != caller {
		return "", &CrossTenantDeniedError{
			IdentityTenantID:  caller,
			RequestedTenantID: requested,
			Op:                op,
		}
	}
	return caller, nil
}

// ConfineAuditFilter confines an audit query to the caller's own tenant. It
// is the one tenancy rule every transport applies to an audit query before
// the query reaches a logger, because the loggers are node-local and hold
// every tenant's events.
//
// The returned filter always names the caller's tenant, so an empty request
// filter reads the caller's own events rather than everyone's. A filter
// naming another tenant is refused with *CrossTenantDeniedError. A
// system-tenant caller additionally sees the events that carry no tenant at
// all (audit.Filter.Untenanted): those are platform events, and the platform
// is the system tenant. Every other field of f -- time range, actor, cursor,
// limit -- narrows the result further and cannot widen it, because a logger
// applies the tenant match to every event before it paginates.
func ConfineAuditFilter(ctx context.Context, f audit.Filter) (audit.Filter, error) {
	caller, err := Confine(ctx, f.TenantID, "query audit events")
	if err != nil {
		return audit.Filter{}, err
	}
	f.TenantID = caller
	f.Untenanted = tenantid.IsSystem(caller)
	return f, nil
}
