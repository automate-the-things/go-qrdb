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

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// CertTargetGuard decides whether the caller in ctx may bind a key to target,
// an existing account of tenantID. service.NewCertTargetGuard is the
// production one -- the same guard certs:issue and certs:enroll apply -- so
// every verb that binds a key holds one rule: no Security Officer target
// (their keys come only from the ceremony), and an Owner target only for an
// Owner.
type CertTargetGuard interface {
	AuthorizeCertTarget(ctx context.Context, tenantID string, target *user.User) error
}

// WithCertTargetGuard configures the guard AuthorizeCertBindingTarget
// applies. Without it a binding write is refused: the rule cannot be
// evaluated, and it fails closed.
func WithCertTargetGuard(g CertTargetGuard) Option {
	return func(m *AuthMiddleware) {
		m.certTargets = g
	}
}

// CertTargetGuardRequiredError refuses a users:add_cert_binding write on a
// middleware built without a CertTargetGuard.
type CertTargetGuardRequiredError struct{}

// Error describes the refusal.
func (e *CertTargetGuardRequiredError) Error() string {
	return "auth/middleware: binding a key to an account requires a certificate target guard, and none is configured"
}

// AuthorizeCertBindingTarget gates users:add_cert_binding on the account the
// write targets, read from its record: binding a thumbprint is binding a key,
// so it is held to the certificate target guard exactly as certs:issue and
// certs:enroll are. A nil m enforces nothing, as every AuthMiddleware gate
// does when no RBAC is configured.
func (m *AuthMiddleware) AuthorizeCertBindingTarget(ctx context.Context, userSvc user.UserServicer, userID uint64) error {
	if m == nil {
		return nil
	}
	if m.certTargets == nil {
		return &CertTargetGuardRequiredError{}
	}
	target, err := userSvc.GetUser(ctx, userID)
	if err != nil {
		return err
	}
	if target == nil {
		return &user.UserNotFoundError{ID: userID}
	}
	return m.certTargets.AuthorizeCertTarget(ctx, target.TenantID, target)
}
