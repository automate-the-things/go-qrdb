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

package rest

import (
	"context"
	"net/url"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.ServicePrincipalClient = (*Transport)(nil)

// servicePrincipalBasePath is the collection the service principal routes
// serve.
const servicePrincipalBasePath = "/service-principals"

// CreateServicePrincipal implements transport.ServicePrincipalClient via
// POST /service-principals.
func (t *Transport) CreateServicePrincipal(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	const method = "CreateServicePrincipal"
	if err := t.policyReady(method, req == nil); err != nil {
		return nil, err
	}
	var p transport.ServicePrincipal
	if err := t.postJSONDecode(ctx, method, servicePrincipalBasePath, req, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// GetServicePrincipal implements transport.ServicePrincipalClient via
// GET /service-principals/{id}.
func (t *Transport) GetServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	const method = "GetServicePrincipal"
	if err := t.policyReady(method, false); err != nil {
		return nil, err
	}
	var p transport.ServicePrincipal
	if err := t.getJSONDecode(ctx, method, servicePrincipalPath(id), &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// ListServicePrincipals implements transport.ServicePrincipalClient via
// GET /service-principals/list.
func (t *Transport) ListServicePrincipals(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	const method = "ListServicePrincipals"
	if err := t.policyReady(method, req == nil); err != nil {
		return nil, err
	}
	query := url.Values{}
	if req.TenantID != "" {
		query.Set("tenantID", req.TenantID)
	}
	if req.Page != 0 {
		query.Set("page", strconv.Itoa(req.Page))
	}
	if req.PageSize != 0 {
		query.Set("pageSize", strconv.Itoa(req.PageSize))
	}
	path := servicePrincipalBasePath + "/list"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	var resp transport.ListServicePrincipalsResponse
	if err := t.getJSONDecode(ctx, method, path, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// DisableServicePrincipal implements transport.ServicePrincipalClient via
// POST /service-principals/{id}/disable.
func (t *Transport) DisableServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	const method = "DisableServicePrincipal"
	if err := t.policyReady(method, false); err != nil {
		return nil, err
	}
	var p transport.ServicePrincipal
	if err := t.postJSONDecode(ctx, method, servicePrincipalPath(id)+"/disable", struct{}{}, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// DeleteServicePrincipal implements transport.ServicePrincipalClient via
// DELETE /service-principals/{id}.
func (t *Transport) DeleteServicePrincipal(ctx context.Context, id string) error {
	const method = "DeleteServicePrincipal"
	if err := t.policyReady(method, false); err != nil {
		return err
	}
	return t.deleteNoContent(ctx, method, servicePrincipalPath(id))
}

// BindServicePrincipalCertificate implements transport.ServicePrincipalClient
// via POST /service-principals/{id}/certificates.
func (t *Transport) BindServicePrincipalCertificate(ctx context.Context, req *transport.BindServicePrincipalCertificateRequest) (*transport.ServicePrincipal, error) {
	const method = "BindServicePrincipalCertificate"
	if err := t.policyReady(method, req == nil); err != nil {
		return nil, err
	}
	var p transport.ServicePrincipal
	if err := t.postJSONDecode(ctx, method, servicePrincipalPath(req.ID)+"/certificates", req, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// CreateServicePrincipalClientCredential implements
// transport.ServicePrincipalClient via
// POST /service-principals/{id}/client-credentials.
func (t *Transport) CreateServicePrincipalClientCredential(ctx context.Context, id string) (*transport.ServicePrincipalClientCredential, error) {
	const method = "CreateServicePrincipalClientCredential"
	if err := t.policyReady(method, false); err != nil {
		return nil, err
	}
	var made transport.ServicePrincipalClientCredential
	if err := t.postJSONDecode(ctx, method, servicePrincipalPath(id)+"/client-credentials", struct{}{}, &made); err != nil {
		return nil, err
	}
	return &made, nil
}

// UnbindServicePrincipalCredential implements transport.ServicePrincipalClient
// via DELETE /service-principals/{id}/credentials/{credentialId}.
func (t *Transport) UnbindServicePrincipalCredential(ctx context.Context, id, credentialID string) error {
	const method = "UnbindServicePrincipalCredential"
	if err := t.policyReady(method, false); err != nil {
		return err
	}
	return t.deleteNoContent(ctx, method, servicePrincipalPath(id)+"/credentials/"+url.PathEscape(credentialID))
}

// servicePrincipalPath is the route of one service principal.
func servicePrincipalPath(id string) string {
	return servicePrincipalBasePath + "/" + url.PathEscape(id)
}

// BindServicePrincipalRole implements transport.ServicePrincipalClient via
// PUT /service-principals/{id}/roles/{roleId}.
func (t *Transport) BindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	const method = "BindServicePrincipalRole"
	if err := t.policyReady(method, false); err != nil {
		return nil, err
	}
	var p transport.ServicePrincipal
	if err := t.putJSONDecode(ctx, method, servicePrincipalRolePath(id, roleID), struct{}{}, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// UnbindServicePrincipalRole implements transport.ServicePrincipalClient via
// DELETE /service-principals/{id}/roles/{roleId}.
func (t *Transport) UnbindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	const method = "UnbindServicePrincipalRole"
	if err := t.policyReady(method, false); err != nil {
		return nil, err
	}
	var p transport.ServicePrincipal
	if err := t.deleteJSONDecode(ctx, method, servicePrincipalRolePath(id, roleID), &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// servicePrincipalRolePath is the route of one role of a service principal.
func servicePrincipalRolePath(id, roleID string) string {
	return servicePrincipalPath(id) + "/roles/" + url.PathEscape(roleID)
}
