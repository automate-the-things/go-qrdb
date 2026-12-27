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

package middleware

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// InvalidAuthorizeTargetError reports an Authorize request naming an
// identity without the subject and tenant that identify it.
type InvalidAuthorizeTargetError struct{}

// Error implements error.
func (e *InvalidAuthorizeTargetError) Error() string {
	return "middleware: authorize target identity needs a subject and a tenant"
}

// EvaluateAuthorization answers, through the server's configured auth chain,
// whether target may perform action on resource in the tenant the request
// targets. It is the one implementation behind the Authorize endpoint on
// every transport.
//
// The two results are distinct. err refuses the question itself: an
// unauthenticated caller, a malformed target, or a caller asking about
// another identity without permission.PermissionsResolve in that identity's
// tenant -- the permission that already lets a caller resolve a role set's
// effective permissions, which is all an answer about another identity
// discloses. decision is the answer: nil when target is permitted, the
// authorizer's typed denial otherwise.
//
// A nil target, or one naming the caller's own subject and tenant, asks about
// the caller and needs authentication only (permission.IdentityGated); the
// caller's authenticated identity is evaluated, never the roles the request
// supplies. Another identity is evaluated as supplied, the same contract as
// the embedded RBACClient.Authorize.
func (m *AuthMiddleware) EvaluateAuthorization(ctx context.Context, target *auth.Identity, resource, action string) (decision, err error) {
	caller := auth.IdentityFromContext(ctx)
	if m == nil || caller == nil || caller.Subject == "" {
		return nil, auth.ErrUnauthenticated
	}
	subject := caller
	if target != nil && (target.Subject != caller.Subject || target.TenantID != caller.TenantID) {
		if target.Subject == "" || target.TenantID == "" {
			return nil, &InvalidAuthorizeTargetError{}
		}
		if err := m.AuthorizeTenant(ctx, target.TenantID, permission.PermissionsResolve); err != nil {
			return nil, err
		}
		subject = target
	} else if err := m.revalidate(ctx, caller); err != nil {
		return nil, err
	}
	// The decision is the one the subject's own operation would get from
	// decide, tenant status first: a suspended or disabled tenant's identity
	// is never answered allowed. A status that cannot be read is an error,
	// not a decision, so the caller retries rather than caching a denial.
	if err := m.checkTenantActive(ctx, subject.TenantID); err != nil {
		var notActive *TenantNotActiveError
		if errors.As(err, &notActive) {
			return err, nil
		}
		return nil, err
	}
	return m.authorizer.Authorize(ctx, subject, resource, action), nil
}
