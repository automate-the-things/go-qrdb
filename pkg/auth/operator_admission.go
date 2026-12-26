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

package auth

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// operatorAdmissionKey carries an admitted operator identity write: a
// platform operator, of its own tenant, admitted to write another tenant's
// users or roles under that tenant's operator-access policy.
type operatorAdmissionKey struct{}

type operatorAdmission struct {
	target, operatorTenant string
}

// WithOperatorIdentityWrite records in ctx that the principal, of tenant
// operatorTenant, was admitted (and the admission recorded) to write the
// identity records of tenant target. The middleware's operator-access gate
// sets it; nothing else may.
func WithOperatorIdentityWrite(ctx context.Context, target, operatorTenant string) context.Context {
	return context.WithValue(ctx, operatorAdmissionKey{}, operatorAdmission{
		target:         tenantid.Normalize(target),
		operatorTenant: tenantid.Normalize(operatorTenant),
	})
}

// GrantAuthorityTenant returns the tenant whose authority judges a grant
// the principal in ctx makes in target (role.ValidateGrantable): target
// itself, or, for an operator admitted to write target's identity records,
// the operator's own tenant. The operator holds no role in target; what it
// may grant there is what it holds where it is an operator, so the grant
// rule -- a grantor grants only what it holds -- still binds it.
func GrantAuthorityTenant(ctx context.Context, target string) string {
	if a, ok := ctx.Value(operatorAdmissionKey{}).(operatorAdmission); ok && a.target == tenantid.Normalize(target) {
		return a.operatorTenant
	}
	return target
}
