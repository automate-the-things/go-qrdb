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
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// transportKey is the context key under which WithTransport records the
// transport a request is authenticated on.
type transportKey struct{}

// WithTransport records in ctx the transport whose request is about to be
// authenticated. A listener names itself before it authenticates, so a
// managed service principal is admitted only on the transports its creator
// named. A request no listener named a transport for admits no managed
// principal.
func WithTransport(ctx context.Context, transport Transport) context.Context {
	return context.WithValue(ctx, transportKey{}, transport)
}

// transportFrom returns the transport WithTransport recorded, and "" when
// none is.
func transportFrom(ctx context.Context) Transport {
	transport, _ := ctx.Value(transportKey{}).(Transport)
	return transport
}

// finalizeServiceLogin admits a service principal that proved one of its
// credentials on this node: with the roles its record binds, and only on a
// transport its record admits it on.
func (m *AuthMiddleware) finalizeServiceLogin(ctx context.Context, identity *auth.Identity, login auth.ServiceLogin) (context.Context, *auth.Identity, error) {
	admitted, identity, err := m.finalizeServiceRoles(ctx, identity, login)
	if err != nil {
		return ctx, nil, err
	}
	if err := m.checkServiceTransport(admitted, identity, login); err != nil {
		return ctx, nil, err
	}
	return admitted, identity, nil
}

// finalizeServiceRoles admits a service principal to its active tenant with
// the roles its record binds. It is never its tenant's owner, whatever those
// roles are: that is what an account of the tenant's administrator is, and
// finalizeWithoutAccount has decided it before they are set.
func (m *AuthMiddleware) finalizeServiceRoles(ctx context.Context, identity *auth.Identity, login auth.ServiceLogin) (context.Context, *auth.Identity, error) {
	ctx, identity, err := m.finalizeWithoutAccount(ctx, identity)
	if err != nil {
		return ctx, nil, err
	}
	identity.Roles = slices.Clone(login.RoleIDs)
	return ctx, identity, nil
}

// checkServiceTransport refuses a managed service principal on every
// transport its creator did not name, and records the refusal in the
// principal's tenant. It runs after the credential was proven, so the refusal
// tells nothing to a caller that holds no credential.
func (m *AuthMiddleware) checkServiceTransport(ctx context.Context, identity *auth.Identity, login auth.ServiceLogin) error {
	if !login.Managed {
		return nil
	}
	transport := string(transportFrom(ctx))
	if transport != "" && slices.Contains(login.Transports, transport) {
		return nil
	}
	refusal := &auth.ServiceTransportError{PrincipalID: login.PrincipalID, Transport: transport}
	if err := m.auditDecision(ctx, identity, "", refusal); err != nil {
		return err
	}
	return refusal
}
