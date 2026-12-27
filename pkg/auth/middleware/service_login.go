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
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Audit metadata keys a service principal's authorization record carries.
const (
	servicePrincipalAuditKey  = "service_principal_id"
	serviceCredentialAuditKey = "service_credential_id"
)

// WithServiceCredentials sets where the record of a forwarded service login
// is read. Without it every such request is refused.
func WithServiceCredentials(creds auth.ServiceCredentials) Option {
	return func(m *AuthMiddleware) { m.services = creds }
}

// authenticateForwardedService rebuilds the service principal of a forwarded
// request from this node's own read of its record, which must still hold the
// credential and have the asserted name. The node that forwarded the request
// authenticated the caller and refused a transport the principal is not
// admitted on, so the link between the two nodes is not checked as one.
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
	login, ok := auth.ServiceLoginOf(identity)
	if !ok {
		return ctx, nil, errOnBehalfRejected
	}
	return m.finalizeServiceRoles(ctx, identity, login)
}

// finalizeWithoutAccount admits a service's identity to its active tenant. A
// service has no user account, so it holds no groups, bindings or record
// attributes, and is never looked up as a user of the same name. It holds no
// roles either, until finalizeServiceRoles sets those its own record binds.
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
// authorization record carries, and nil for any other identity. When err
// refuses the principal the transport it came in on, the record names that
// transport.
func serviceLoginAuditMetadata(identity *auth.Identity, err error) map[string]string {
	login, ok := auth.ServiceLoginOf(identity)
	if !ok {
		return nil
	}
	meta := map[string]string{
		servicePrincipalAuditKey:  login.PrincipalID,
		serviceCredentialAuditKey: login.CredentialID,
	}
	var refusal *auth.ServiceTransportError
	if errors.As(err, &refusal) {
		meta[admitTransportAuditKey] = refusal.Transport
	}
	return meta
}
