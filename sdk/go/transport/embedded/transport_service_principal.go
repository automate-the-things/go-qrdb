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

	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.ServicePrincipalClient = (*Transport)(nil)

// ServicePrincipalClient implementation: direct calls into the injected
// serviceprincipal.Store. The tenant acted on is the one bound to ctx (see
// sdk.ContextWithTenant), or the system tenant when none is bound; the store
// refuses a request that names any other tenant.

// CreateServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipal(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "CreateServicePrincipal", req == nil)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.Create(ctx, req)
}

// GetServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) GetServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "GetServicePrincipal", false)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.Get(ctx, id)
}

// ListServicePrincipals implements transport.ServicePrincipalClient.
func (t *Transport) ListServicePrincipals(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "ListServicePrincipals", req == nil)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.List(ctx, req)
}

// DisableServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DisableServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "DisableServicePrincipal", false)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.Disable(ctx, id)
}

// DeleteServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DeleteServicePrincipal(ctx context.Context, id string) error {
	ctx, err := t.servicePrincipalsReady(ctx, "DeleteServicePrincipal", false)
	if err != nil {
		return err
	}
	_, err = t.servicePrincipals.Delete(ctx, id)
	return err
}

// BindServicePrincipalCertificate implements transport.ServicePrincipalClient.
func (t *Transport) BindServicePrincipalCertificate(ctx context.Context, req *transport.BindServicePrincipalCertificateRequest) (*transport.ServicePrincipal, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "BindServicePrincipalCertificate", req == nil)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.BindCertificate(ctx, req)
}

// CreateServicePrincipalClientCredential implements
// transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipalClientCredential(ctx context.Context, id string) (*transport.ServicePrincipalClientCredential, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "CreateServicePrincipalClientCredential", false)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.CreateClientCredential(ctx, id)
}

// UnbindServicePrincipalCredential implements transport.ServicePrincipalClient.
func (t *Transport) UnbindServicePrincipalCredential(ctx context.Context, id, credentialID string) error {
	ctx, err := t.servicePrincipalsReady(ctx, "UnbindServicePrincipalCredential", false)
	if err != nil {
		return err
	}
	_, err = t.servicePrincipals.Unbind(ctx, id, credentialID)
	return err
}

// servicePrincipalsReady runs the checks every service principal method
// shares, in the order policyReady runs them.
func (t *Transport) servicePrincipalsReady(ctx context.Context, method string, nilRequest bool) (context.Context, error) {
	ctx, err := t.admit(ctx, method)
	if err != nil {
		return ctx, err
	}
	if err := t.authorize(ctx, method); err != nil {
		return ctx, err
	}
	if t.servicePrincipals == nil {
		return ctx, &NilServiceError{Service: "serviceprincipal.Store"}
	}
	if nilRequest {
		return ctx, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	return ctx, nil
}

// WithServicePrincipals injects the service principal store. Without it every
// ServicePrincipalClient method returns *NilServiceError.
func WithServicePrincipals(store serviceprincipal.Store) Option {
	return func(t *Transport) {
		t.servicePrincipals = store
	}
}

// BindServicePrincipalRole implements transport.ServicePrincipalClient.
func (t *Transport) BindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "BindServicePrincipalRole", false)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.BindRole(ctx, id, roleID, t.authMW.ServiceRoleBinding(t.roleSvc, id))
}

// UnbindServicePrincipalRole implements transport.ServicePrincipalClient.
func (t *Transport) UnbindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	ctx, err := t.servicePrincipalsReady(ctx, "UnbindServicePrincipalRole", false)
	if err != nil {
		return nil, err
	}
	return t.servicePrincipals.UnbindRole(ctx, id, roleID, t.authMW.ServiceRoleUnbinding())
}
