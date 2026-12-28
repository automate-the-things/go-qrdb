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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// This file is the embedded transport's half of the tenant-administration
// authorization surface (sdk/go/transport/embedded/tenant.go and
// tenant_seal.go): the probe that found the embedded transport performing no
// tenancy or permission check on GetTenant, ListTenants, UpdateTenant,
// DeleteTenant, ReconcileDeletedTenants or the TenantBarrier* operations.
//
// Every helper below delegates to the SAME *authmw.AuthMiddleware decision
// the network transports enforce (pkg/auth/middleware), resolved against the
// SAME pkg/permission operation table -- there is no second, embedded-only
// permission table. AuthorizeTenant is the full-decision check: it charges
// the rate-limit token and writes the audit record exactly as the network
// transports' entry check does, against whatever tenant it is given.
//
// The embedded transport has no router to run an entry-level check ahead of
// a handler, so where a network transport's route middleware authorizes the
// ambient-self ENTRY check (charging the rate-limit token and writing the
// audit record) before its handler's target RE-check runs, the embedded
// handler calls BOTH explicitly, in the same order: see UpdateTenant
// (tenant.go) for the one operation with a re-check that charges neither on
// a grant (AuthorizeTenantTarget), where skipping the entry check would
// leave a successful call charged and audited nowhere at all. Every other
// helper below (authorizeTenantTarget alone, authorizeTenantBarrierInit,
// authorizeTenantBarrierSealedOp) calls AuthorizeTenant/the AuthMiddleware
// method that itself charges the FULL decision, so it needs no separate
// entry check of its own.
//
// A nil t.authMW means no AuthMiddleware was installed -- the node runs with
// RBAC disabled, matching --auth-enabled=false on every network transport --
// and every helper here is a deliberate no-op in that case, exactly as
// AuthMiddleware-gated role-assignment writes already are (rbac.go,
// transport_auth.go).

// authorizeTenantSelf authorizes perm against the caller's own (ambient)
// tenant: the check for an operation that names no target tenant of its own
// (CreateTenant, ListTenants' entry check, ListDeletedTenants,
// ReconcileDeletedTenants). For a ScopeCross permission -- every one of
// those four -- the target is irrelevant to the decision; the RBAC
// authorizer admits only a system-tenant identity regardless of what tenant
// context names. For a ScopeSelf permission it is the ordinary "act on
// yourself" check.
func (t *Transport) authorizeTenantSelf(ctx context.Context, perm permission.Permission) error {
	if t.authMW == nil {
		return nil
	}
	return t.authMW.AuthorizeTenant(ctx, tenant.FromContext(ctx), perm)
}

// authorizeTenantTarget authorizes perm against the tenant the request
// NAMES, not the caller's ambient tenant: the re-check every tenant-record
// operation (get, update, delete, quotas, entitlements) and every
// ScopeTenantOnly barrier operation needs, because a tenant-local Admin's
// ScopeSelf grant is otherwise checked against itself and would admit it on
// ANY tenant id the request carries -- exactly the probe scenario (a caller
// bound to tenant "acme" deleting "globex" or "system").
func (t *Transport) authorizeTenantTarget(ctx context.Context, tenantID string, perm permission.Permission) error {
	if t.authMW == nil {
		return nil
	}
	return t.authMW.AuthorizeTenant(ctx, tenantid.Normalize(tenantID), perm)
}

// authorizeTenantRecord authorizes a read or delete of the named tenant's
// registry record, and a read or change of its enrollment settings: the
// ambient-self ENTRY check (which charges the rate-limit token and writes the
// audit record, as a network transport's route middleware does), then AuthorizeTenantTarget against the named tenant, which
// also admits a system-tenant holder of the matching *:cross permission.
func (t *Transport) authorizeTenantRecord(ctx context.Context, tenantID string, perm permission.Permission) error {
	if err := t.authorizeTenantSelf(ctx, perm); err != nil {
		return err
	}
	if t.authMW == nil {
		return nil
	}
	return t.authMW.AuthorizeTenantTarget(ctx, tenantid.Normalize(tenantID), perm)
}

// authorizeTenantUpdate authorizes a tenant PATCH the same way
// AuthMiddleware.AuthorizeTenantUpdate does on every network transport:
// tenants:update against the named tenant, plus tenants:set_isolation (a
// platform-operator permission) when the patch also changes the isolation
// tier.
func (t *Transport) authorizeTenantUpdate(ctx context.Context, tenantID string, patch tenant.TenantPatch) error {
	if t.authMW == nil {
		return nil
	}
	return t.authMW.AuthorizeTenantUpdate(ctx, tenantID, patch)
}

// authorizeTenantBarrierInit authorizes a tenant barrier initialization
// through the shared trust-on-first-init bootstrap rule
// (AuthMiddleware.AuthorizeTenantBarrierInit): the full tenant_barrier:init
// RBAC check, with the one-time fallback that admits the tenant's own
// identity before any role granting that permission could structurally
// exist.
func (t *Transport) authorizeTenantBarrierInit(ctx context.Context, tenantID string) error {
	if t.authMW == nil {
		return nil
	}
	return t.authMW.AuthorizeTenantBarrierInit(ctx, tenantID, t.tenantSvc)
}

// authorizeTenantBarrierSealedOp authorizes a tenant barrier operation that
// must stay reachable while the tenant's own IAM is unreachable (status,
// unseal) through the shared sealed-window rule
// (AuthMiddleware.AuthorizeTenantBarrierSealedOp).
func (t *Transport) authorizeTenantBarrierSealedOp(ctx context.Context, tenantID string, perm permission.Permission) error {
	if t.authMW == nil {
		return nil
	}
	return t.authMW.AuthorizeTenantBarrierSealedOp(ctx, tenantID, perm)
}

// filterTenantList narrows tenants to what the caller may enumerate
// (AuthMiddleware.FilterTenantList): every tenant for a caller holding
// tenants:list:cross, and only the caller's own tenant for anyone else. A nil
// t.authMW (RBAC disabled) returns tenants unfiltered, matching every other
// helper in this file.
func (t *Transport) filterTenantList(ctx context.Context, tenants []tenant.TenantInfo) ([]tenant.TenantInfo, error) {
	if t.authMW == nil {
		return tenants, nil
	}
	return t.authMW.FilterTenantList(ctx, tenants)
}

// TenantBarrierQuorumBegin and TenantBarrierQuorumSubmit carry no RBAC
// permission of their own -- a Security Officer or custodian authenticates
// through the quorum factor it presents (a certificate, a PIN), not an RBAC
// role, exactly as the per-tenant share-claim handshake does. They are
// IdentityGated on every network transport and "public redeem" on this one:
// what they must still do, which they did not do at all before this file,
// is mark ctx with the SAME claimContext provenance the share-claim
// handshake marks it with, so the seal/ceremony layer underneath sees a
// presented certificate or the in-process marker exactly as it would for a
// claim -- see tenant.go's calls to claimContext for TenantBarrierQuorumBegin
// and TenantBarrierQuorumSubmit.
