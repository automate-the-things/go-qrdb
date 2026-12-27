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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Audit metadata keys a service principal's authorization record carries.
const (
	servicePrincipalAuditKey  = "service_principal_id"
	serviceCredentialAuditKey = "service_credential_id"
)

// WithServiceCredentials sets where a service principal's record is read: for
// a forwarded login, and again at every call. Without it every such request is
// refused.
func WithServiceCredentials(creds auth.ServiceCredentials) Option {
	return func(m *AuthMiddleware) { m.services = creds }
}

// authenticateForwardedService rebuilds the service principal of a forwarded
// request from this node's own read of its record, which must still hold the
// credential and have the asserted name.
func (m *AuthMiddleware) authenticateForwardedService(ctx context.Context, assertion *forward.CallerAssertion) (context.Context, *auth.Identity, error) {
	if assertion.HolderProfile != "" || assertion.Delegation != "" {
		return ctx, nil, errOnBehalfRejected
	}
	identity, err := auth.ForwardedServiceLogin(ctx, m.services, assertion.TenantID, assertion.ServicePrincipalID, assertion.ServiceCredentialID)
	if err != nil {
		return ctx, nil, err
	}
	if identity.Subject != assertion.Subject {
		return ctx, nil, errOnBehalfRejected
	}
	identity.Metadata[authSourceMetadataKey] = authSourceOnBehalf
	identity.Metadata["forwarder_nodeid"] = assertion.ForwarderNodeID
	return m.finalizeIdentity(ctx, identity, unknownMethod())
}

// revalidate asks again for the record behind identity: a service principal's
// own, or its delegation's certificate and records. It runs at every
// authorization decision and at every admission of an open session or stream,
// so a service disabled or deleted on any member is refused by this one at
// the next call of a connection it already holds. The record is read from the
// store with the strong read a login makes, never kept, and a read that fails
// refuses the call. It is a no-op for every other identity.
func (m *AuthMiddleware) revalidate(ctx context.Context, identity *auth.Identity) error {
	login, ok := auth.ServiceLoginOf(identity)
	if !ok {
		return m.revalidateDelegation(ctx, identity)
	}
	_, err := auth.ForwardedServiceLogin(ctx, m.services, login.TenantID, login.PrincipalID, login.CredentialID)
	return err
}

// finalizeWithoutAccount admits a service's identity to its active tenant. A
// service has no user account, so it holds no roles, groups, bindings or
// record attributes, and is never looked up as a user of the same name.
func (m *AuthMiddleware) finalizeWithoutAccount(ctx context.Context, identity *auth.Identity) (context.Context, *auth.Identity, error) {
	identity.TenantID = tenantid.Normalize(identity.TenantID)
	if err := m.checkTenantActive(ctx, identity.TenantID); err != nil {
		return ctx, nil, err
	}
	identity.Roles = nil
	identity.Groups = nil
	identity.RoleBindings = nil
	identity.Attributes = nil
	// TenantOwner has one source on this path too, decideTenantOwner: the
	// verifier's claim is cleared, and an identity with no roles is decided
	// not owner (and refused when no role store is configured, as every
	// other authenticated identity is).
	identity.TenantOwner = false
	if err := m.decideTenantOwner(ctx, identity); err != nil {
		return ctx, nil, err
	}
	ctx = auth.WithIdentity(ctx, identity)
	return tenant.WithTenantID(ctx, identity.TenantID), identity, nil
}

// serviceLoginAuditMetadata returns the metadata a service principal's
// authorization record carries, and nil for any other identity.
func serviceLoginAuditMetadata(identity *auth.Identity) map[string]string {
	login, ok := auth.ServiceLoginOf(identity)
	if !ok {
		return nil
	}
	return map[string]string{
		servicePrincipalAuditKey:  login.PrincipalID,
		serviceCredentialAuditKey: login.CredentialID,
	}
}
