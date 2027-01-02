//go:build qrdb_sql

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

package sessionguard

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// TenantAdmission returns the Admission of mw's tenant status gate, the one
// every SQL listener's guard is built with. A tenant is revoked once the chain
// refuses it as not active -- suspended or disabled -- and the guard closes
// its connections: a MySQL server-side cursor is fetched inside vitess, and a
// suspended PostgreSQL portal is resumed inside psql-wire, so what such a
// connection already holds would otherwise keep serving rows. A status the
// chain cannot read revokes nothing; the connection's next statement is
// refused for it. A service principal is asked about by itself
// (CallerRevoked).
func TenantAdmission(mw *authmw.AuthMiddleware) Admission {
	return tenantAdmission{mw: mw}
}

// tenantAdmission is the guard's view of the auth chain's tenant status gate
// (TenantAdmission).
type tenantAdmission struct {
	mw *authmw.AuthMiddleware
}

var _ Admission = tenantAdmission{}

// Revoked implements Admission.
func (a tenantAdmission) Revoked(ctx context.Context, tenantID string) bool {
	var notActive *authmw.TenantNotActiveError
	return errors.As(a.mw.AdmitTenant(ctx, tenantID), &notActive)
}

// CallerRevoked implements Admission: a service principal the chain no longer
// admits loses its connection, one whose record it cannot read included. The
// guard's own Stop is no refusal.
func (a tenantAdmission) CallerRevoked(ctx context.Context, caller *auth.Identity) bool {
	err := a.mw.AdmitIdentity(ctx, caller)
	return err != nil && ctx.Err() == nil
}
