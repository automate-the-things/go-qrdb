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

package wiring

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantDecisionInvalidator is an authorizer that caches decisions per
// tenant (*rbac.RBACAuthorizer).
type tenantDecisionInvalidator interface {
	InvalidateTenant(tenantID string)
}

// credentialRevoker is the tenant.CredentialRevoker the auth middleware
// wires into the tenant service it gates on (go-qrdb#1788). DeleteTenant
// calls it past the fence, before the keyspace is reclaimed:
//
//   - the tenant status cache drops the tenant, so the next admission reads
//     the tombstone and every credential the tenant issued -- an mTLS
//     certificate, a delegation, a bearer token or API key an embedder
//     authenticator validates, an open SQL session -- is refused at once,
//     not after the cache's TTL;
//   - the RBAC decision cache drops the tenant's subjects.
//
// Login factors (credential and SPKI lookups) live in the tenant's own
// store, which the keyspace reclaim removes; qrdb keeps no token or API-key
// store of its own. Both steps are in-memory and idempotent.
type credentialRevoker struct {
	status    middleware.TenantStatusInvalidator
	decisions tenantDecisionInvalidator
}

var _ tenant.CredentialRevoker = (*credentialRevoker)(nil)

var errNoTenantID = errors.New("wiring: credential revocation needs a tenant id")

func (r *credentialRevoker) RevokeTenantCredentials(_ context.Context, tenantID string) error {
	if tenantID == "" {
		return errNoTenantID
	}
	if r.status != nil {
		r.status.Invalidate(tenantID)
	}
	if r.decisions != nil {
		r.decisions.InvalidateTenant(tenantID)
	}
	return nil
}

// wireCredentialTeardown sets the revoker on tenants when it takes one.
// status is the reader the middleware gates on; authz the authorizer it
// decides with. Either may hold nothing to invalidate.
func wireCredentialTeardown(tenants any, status middleware.TenantStatusReader, authz any) {
	wiring, ok := tenants.(tenant.CredentialTeardownWiring)
	if !ok {
		return
	}
	r := &credentialRevoker{}
	if inv, ok := status.(middleware.TenantStatusInvalidator); ok {
		r.status = inv
	}
	if inv, ok := authz.(tenantDecisionInvalidator); ok {
		r.decisions = inv
	}
	wiring.SetCredentialRevoker(r)
}
