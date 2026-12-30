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
	"log/slog"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The tenant-administration surface is the one place where the tenant a
// request NAMES is not the tenant it runs in. Every transport's entry check
// authorizes the route's permission against the caller's own tenant, and the
// built-in Admin role holds tenants:read, tenants:update, tenants:delete and
// tenants:list in every tenant -- so without a second check a tenant-local
// Admin could read, change, delete or list ANY tenant. The decisions below are
// that second check, and they live here so the transports cannot drift apart
// on it.
//
// Creating a tenant and setting its quotas, entitlements or isolation tier
// need no second check of their own: tenants:create, tenants:set_quotas,
// tenants:set_entitlements and tenants:set_isolation are ScopeCross
// (pkg/permission/tenant_provisioning_scope.go), so the entry check itself
// admits only a system-tenant identity.

// AuthorizeTenantUpdate authorizes patch against the tenant it names.
// tenants:update covers only what a tenant may edit on itself, its display
// name, description and metadata; a patch that changes the isolation tier additionally needs
// tenants:set_isolation, a platform-operator permission. Both are re-checks
// behind the transport's tenants:update entry check (AuthorizeTenantTarget)
// and charge no further rate-limit token.
func (m *AuthMiddleware) AuthorizeTenantUpdate(ctx context.Context, tenantID string, patch tenant.TenantPatch) error {
	// tenants:update gates the display name, the description, the metadata
	// and the isolation policy (and a no-op/empty patch, as a baseline). A
	// policy change takes this check whatever else the patch carries: a
	// status or isolation type alongside it must not lift the gate. A pure isolation-type change needs tenants:set_isolation
	// ONLY, and a pure status change tenants:set_status ONLY: the
	// system-tenant lift tenants:update relied on for these cases was removed
	// (owner ruling, 2026-10-01), and both are platform-operator, ScopeCross
	// permissions that decide on their own without needing the self-scope
	// permission alongside them. A tenant admin holds tenants:update on its
	// own tenant, so neither may ride the baseline.
	// A registration-mode change needs tenants:set_registration (self-scoped:
	// a tenant admin holds it on its own tenant), never the baseline alone.
	if patch.Name != "" || patch.Description != nil || patch.Metadata != nil || patch.IsolationPolicy != "" || (patch.IsolationType == "" && patch.Status == nil && patch.RegistrationMode == "") {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsUpdate); err != nil {
			return err
		}
	}
	if patch.IsolationType != "" {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsSetIsolation); err != nil {
			return err
		}
	}
	if patch.Status != nil {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsSetStatus); err != nil {
			return err
		}
	}
	if patch.RegistrationMode != "" {
		if err := m.AuthorizeTenantTarget(ctx, tenantID, permission.TenantsSetRegistration); err != nil {
			return err
		}
	}
	return nil
}

// FilterTenantList narrows tenants, the result of TenantServicer.ListTenants,
// to what the caller may enumerate. A caller holding tenants:list:cross
// against the system tenant sees every tenant; any other caller sees only its
// own tenant, because the full list discloses every tenant's configuration --
// data_root included -- to a principal with no authority over them.
//
// The tenants:list:cross check is a CAPABILITY PROBE, not an access decision:
// the request itself was already authorized (and recorded) by the entry
// check's tenants:list, and either outcome here answers it. So the probe is
// decide-only -- it charges no rate-limit token and writes no audit record.
// Recording it would log a denial for every ordinary tenant-Admin list, and
// would make a tenant Admin's list fail whenever the audit sink could not
// record that non-event.
//
// Only an RBAC refusal narrows the list. Any other failure -- an
// unauthenticated context, a sealed tenant IAM, an RBAC resolution error --
// is returned, so the caller is refused rather than silently answered.
func (m *AuthMiddleware) FilterTenantList(ctx context.Context, tenants []tenant.TenantInfo) ([]tenant.TenantInfo, error) {
	caller := auth.IdentityFromContext(ctx)
	if caller == nil {
		return nil, auth.ErrUnauthenticated
	}
	if err := m.revalidateDelegation(ctx, caller); err != nil {
		return nil, err
	}
	err := m.decide(tenant.WithTenantID(ctx, tenantid.System), caller, permission.TenantsListCross)
	if err == nil {
		return tenants, nil
	}
	if ClassifyAuthError(err) != AuthFailureUnauthorized {
		return nil, err
	}
	own := make([]tenant.TenantInfo, 0, 1)
	for i := range tenants {
		if tenants[i].ID == caller.TenantID {
			own = append(own, tenants[i])
		}
	}
	return own, nil
}

// crossTenantReadPermission maps a tenant-local IAM read permission to the
// ScopeCross permission that lets the system tenant perform the same read
// against ANOTHER tenant (#1768). Only reads and lists have an entry: there
// is no cross-tenant create, update or delete of roles or users. TenantsRead
// is here for the tenant's enrollment settings, which its own IAM store holds
// as it does its users; its registry entry is read through
// AuthorizeTenantTarget alone.
var crossTenantReadPermission = map[permission.Permission]permission.Permission{
	permission.RolesRead:   permission.RolesReadCross,
	permission.RolesList:   permission.RolesListCross,
	permission.UsersRead:   permission.UsersReadCross,
	permission.UsersList:   permission.UsersListCross,
	permission.TenantsRead: permission.TenantsReadCross,
}

// AuthorizeCrossTenantRead admits a role or user read or list that names
// the target tenant targetTenantID, and returns the context the service
// call must run under.
//
// When targetTenantID is empty or the caller's own tenant, the request is
// tenant-local: ctx is returned unchanged and the entry check that already
// ran for perm stands. Otherwise the caller must hold the ScopeCross
// sibling of perm (roles:read:cross, roles:list:cross, users:read:cross,
// users:list:cross), decided against the system tenant exactly as
// tenants:read:cross is in AuthorizeTenantTarget; on success the returned
// context carries targetTenantID, so the per-tenant routing services
// resolve the target tenant's own store in standalone and raft alike. A
// refusal is audited and returned; a perm with no cross sibling is refused
// with the cross-tenant error the routing services already return.
//
// A granted read reaches only a tenant whose effective isolation policy is
// operator-access (checkCrossReadIsolation): a strict tenant, or one whose
// policy cannot be resolved, is refused with *CrossTenantIsolationError
// (owner question 363 decides whether strict tenants are ever readable).
// Tenant ids are compared in tenantid.Normalize form on both sides.
//
// A nil middleware means auth is disabled: ctx is returned unchanged, so
// the request reaches the service exactly as it did before this check.
func (m *AuthMiddleware) AuthorizeCrossTenantRead(ctx context.Context, targetTenantID string, perm permission.Permission) (context.Context, error) {
	if m == nil {
		return ctx, nil
	}
	identity := auth.IdentityFromContext(ctx)
	if identity == nil {
		return nil, auth.ErrUnauthenticated
	}
	if targetTenantID == "" {
		return ctx, nil
	}
	target := tenantid.Normalize(targetTenantID)
	if target == tenantid.Normalize(identity.TenantID) {
		return ctx, nil
	}
	cross, ok := crossTenantReadPermission[perm]
	if !ok {
		return nil, &tenant.CrossTenantDeniedError{
			IdentityTenantID:  identity.TenantID,
			RequestedTenantID: targetTenantID,
			Op:                perm.String(),
		}
	}
	if err := m.revalidateDelegation(ctx, identity); err != nil {
		if auditErr := m.auditCrossRead(ctx, identity, cross, target, err); auditErr != nil {
			return nil, auditErr
		}
		return nil, err
	}
	if err := m.decide(tenant.WithTenantID(ctx, tenantid.System), identity, cross); err != nil {
		if auditErr := m.auditCrossRead(tenant.WithTenantID(ctx, target), identity, cross, target, err); auditErr != nil {
			return nil, auditErr
		}
		return nil, err
	}
	// Only a :cross holder gets here, so nothing about the target tenant
	// (its existence, its policy) is disclosed to anyone else.
	if err := m.checkCrossReadIsolation(ctx, identity, target, cross); err != nil {
		if auditErr := m.auditCrossRead(tenant.WithTenantID(ctx, target), identity, cross, target, err); auditErr != nil {
			return nil, auditErr
		}
		return nil, err
	}
	// An admitted read of another tenant's records is recorded, and is
	// refused when the record cannot be written.
	if err := m.auditCrossRead(tenant.WithTenantID(ctx, target), identity, cross, target, nil); err != nil {
		return nil, err
	}
	return tenant.WithTenantID(ctx, target), nil
}

// Audit metadata keys of a cross-tenant read record.
const (
	crossReadTargetTenantAuditKey    = "target_tenant"
	crossReadPrincipalAuditKey       = "principal"
	crossReadPrincipalTenantAuditKey = "principal_tenant"
)

// auditCrossRead records a cross-tenant read decision in the platform
// trail: the entry names the principal (subject and home tenant) and the
// target tenant, beside any delegation metadata. A refusal follows the
// configured audit failure policy, as every authorize record does. An
// admitted read is refused when its record cannot be written, whatever the
// policy: an operator's read of a tenant's identity records is never left
// unrecorded. With no audit logger configured nothing is recorded.
func (m *AuthMiddleware) auditCrossRead(ctx context.Context, identity *auth.Identity, cross permission.Permission, target string, decision error) error {
	if m.audit == nil {
		return m.auditDecision(ctx, identity, cross, decision)
	}
	meta, delegated := delegationAuditMetadata(identity)
	if meta == nil {
		meta = make(map[string]string, 3)
	}
	meta[crossReadTargetTenantAuditKey] = target
	meta[crossReadPrincipalAuditKey] = identity.Subject
	meta[crossReadPrincipalTenantAuditKey] = identity.TenantID

	result := audit.ResultSuccess
	if decision != nil {
		result = audit.ResultDenied
	}
	auditErr := m.audit.Log(ctx, &audit.Entry{
		Timestamp: time.Now().UTC(),
		Subject:   identity.Subject,
		TenantID:  identity.TenantID,
		Action:    "auth.authorize",
		Resource:  cross.String(),
		Result:    result,
		Metadata:  meta,
	})
	if auditErr == nil {
		return nil
	}
	policy := m.auditFailure
	if delegated || decision == nil {
		policy = audit.FailClosed
	}
	auditWriteFailures().With(auditFailureOutcomes[policy]).Inc()
	slog.Error("auth/middleware: cross-tenant read audit failed",
		"error", auditErr,
		"subject", identity.Subject,
		"tenant", identity.TenantID,
		"target_tenant", target,
		"permission", cross.String(),
		"policy", policy.String(),
	)
	if policy == audit.FailOpen {
		return nil
	}
	return &audit.GateError{Component: authorizeComponent, Err: auditErr}
}

// checkCrossReadIsolation refuses a cross-tenant read of target unless its
// effective isolation policy (tenant.EffectiveIsolationPolicy of the cluster
// floor and the tenant's own policy) is operator-access. A strict tenant is
// never reachable from outside (docs/multi-tenancy/architecture.md), and a
// policy that cannot be resolved -- no reader wired, the target not a
// well-formed tenant id, either read failing -- refuses as well. The reads
// are uncached: the policy only ever tightens, and a cached "operator-access"
// would admit a read for as long as it was served after the tenant went
// strict.
func (m *AuthMiddleware) checkCrossReadIsolation(ctx context.Context, identity *auth.Identity, target string, cross permission.Permission) error {
	refuse := func(policy tenant.ClusterIsolationPolicy, err error) error {
		return &CrossTenantIsolationError{
			IdentityTenantID: identity.TenantID,
			TenantID:         target,
			Op:               cross.String(),
			Policy:           policy,
			Err:              err,
		}
	}
	if m.isolation == nil {
		return refuse("", errIsolationReaderUnwired)
	}
	// Tenant ids are SPIFFE trust domains: no case or whitespace variant of
	// one is a tenant id, so a variant is refused here rather than folded
	// onto (or read past) the tenant it resembles.
	if tenantid.IsSystem(target) {
		return refuse("", errCrossReadSystemTarget)
	}
	if err := spiffe.ValidateTrustDomain(target); err != nil {
		return refuse("", err)
	}
	if err := tenant.ValidateTenantIDShape(target); err != nil {
		return refuse("", err)
	}
	floor, err := m.isolation.ClusterIsolationPolicy(ctx)
	if err != nil {
		return refuse("", err)
	}
	info, err := m.isolation.GetTenant(tenant.WithTenantID(ctx, tenantid.System), target)
	if err != nil {
		return refuse("", err)
	}
	if info == nil {
		return refuse("", tenant.ErrTenantNotFound)
	}
	effective := tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy)
	if effective != tenant.ClusterIsolationPolicyOperatorAccess {
		return refuse(effective, nil)
	}
	return nil
}

// IsolationPolicyReader is what AuthorizeCrossTenantRead and
// AuthorizeOperatorIdentityAccess resolve a target tenant's effective
// isolation policy from: the tenant record (its isolation type and its own
// policy) and the cluster floor. It is read uncached, per access: a tenant
// that has just tightened to strict refuses the next one. TenantService and
// the no-seal tenant service both satisfy it.
type IsolationPolicyReader interface {
	TenantStatusReader
	tenant.ClusterIsolationPolicyReader
}

// WithIsolationPolicyReader gives AuthorizeCrossTenantRead and
// AuthorizeOperatorIdentityAccess the reader they decide a target tenant's
// isolation policy against. Pass the tenant service itself, not a cache.
// Without one every cross-tenant read and every operator access to another
// tenant's identity records is refused (the latter with
// *OperatorAccessUnresolvedError).
func WithIsolationPolicyReader(r IsolationPolicyReader) Option {
	return func(m *AuthMiddleware) { m.isolation = r }
}

var (
	errIsolationReaderUnwired = errors.New("no isolation policy reader is wired")
	errCrossReadSystemTarget  = errors.New("the system tenant is not a cross-read target")
)

// CrossTenantIsolationError refuses a :cross read whose target tenant is not
// reachable from outside: its effective isolation policy is strict (Policy
// set, Err nil), or it could not be resolved (Err says why). It unwraps to
// *tenant.CrossTenantDeniedError, so every transport answers it 403 /
// PermissionDenied whatever the cause, and a resolution failure is never
// retried into an admission.
type CrossTenantIsolationError struct {
	// IdentityTenantID is the caller's authenticated tenant.
	IdentityTenantID string
	// TenantID is the tenant the read named.
	TenantID string
	// Op is the :cross permission the read was decided under.
	Op string
	// Policy is the target's effective isolation policy, when resolved.
	Policy tenant.ClusterIsolationPolicy
	// Err is why the policy could not be resolved; nil when it was.
	Err error
}

func (e *CrossTenantIsolationError) Error() string {
	if e.Err != nil {
		return "auth: cross-tenant read of tenant " + strconv.Quote(e.TenantID) +
			" refused: its isolation policy could not be resolved: " + e.Err.Error()
	}
	return "auth: cross-tenant read of tenant " + strconv.Quote(e.TenantID) +
		" refused: its isolation policy is " + string(e.Policy)
}

// Unwrap classifies the refusal as a cross-tenant denial.
func (e *CrossTenantIsolationError) Unwrap() error {
	return &tenant.CrossTenantDeniedError{
		IdentityTenantID:  e.IdentityTenantID,
		RequestedTenantID: e.TenantID,
		Op:                e.Op,
	}
}
