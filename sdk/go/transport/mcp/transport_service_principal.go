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

package mcp

import (
	"context"
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.ServicePrincipalClient = (*Transport)(nil)

// ServicePrincipalClient implementation over the qrdb_service_principal_*
// tools served by pkg/api/mcp/tools_service_principals.go.

// CreateServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipal(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	const method = "CreateServicePrincipal"
	if req == nil {
		return nil, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	args := tenantArgs(req.TenantID)
	args["name"] = req.Name
	if req.Managed {
		args["managed"] = true
	}
	if len(req.Transports) > 0 {
		transports, err := json.Marshal(req.Transports)
		if err != nil {
			return nil, &transport.RequestError{Method: method, Err: err}
		}
		args["transports"] = string(transports)
	}
	return t.servicePrincipal(ctx, method, "qrdb_service_principal_create", args)
}

// GetServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) GetServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "GetServicePrincipal", "qrdb_service_principal_get", map[string]any{"id": id})
}

// ListServicePrincipals implements transport.ServicePrincipalClient.
func (t *Transport) ListServicePrincipals(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	const method = "ListServicePrincipals"
	if req == nil {
		return nil, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	args := tenantArgs(req.TenantID)
	if req.Page != 0 {
		args["page"] = req.Page
	}
	if req.PageSize != 0 {
		args["page_size"] = req.PageSize
	}
	var resp transport.ListServicePrincipalsResponse
	if err := t.jsonTool(ctx, method, "qrdb_service_principal_list", args, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// DisableServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DisableServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "DisableServicePrincipal", "qrdb_service_principal_disable", map[string]any{"id": id})
}

// DeleteServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DeleteServicePrincipal(ctx context.Context, id string) error {
	var deleted struct {
		Deleted bool `json:"deleted"`
	}
	return t.jsonTool(ctx, "DeleteServicePrincipal", "qrdb_service_principal_delete", map[string]any{"id": id}, &deleted)
}

// BindServicePrincipalCertificate implements transport.ServicePrincipalClient.
func (t *Transport) BindServicePrincipalCertificate(ctx context.Context, req *transport.BindServicePrincipalCertificateRequest) (*transport.ServicePrincipal, error) {
	const method = "BindServicePrincipalCertificate"
	if req == nil {
		return nil, &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
	}
	return t.servicePrincipal(ctx, method, "qrdb_service_principal_bind_certificate",
		map[string]any{"id": req.ID, "name": req.Name, "issuer": req.Issuer})
}

// CreateServicePrincipalClientCredential implements
// transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipalClientCredential(ctx context.Context, id string) (*transport.ServicePrincipalClientCredential, error) {
	var made transport.ServicePrincipalClientCredential
	if err := t.jsonTool(ctx, "CreateServicePrincipalClientCredential", "qrdb_service_principal_create_client_credential",
		map[string]any{"id": id}, &made); err != nil {
		return nil, err
	}
	return &made, nil
}

// UnbindServicePrincipalCredential implements transport.ServicePrincipalClient.
func (t *Transport) UnbindServicePrincipalCredential(ctx context.Context, id, credentialID string) error {
	var unbound struct {
		Unbound bool `json:"unbound"`
	}
	return t.jsonTool(ctx, "UnbindServicePrincipalCredential", "qrdb_service_principal_unbind_credential",
		map[string]any{"id": id, "credential_id": credentialID}, &unbound)
}

// servicePrincipal runs a tool that answers with one record.
func (t *Transport) servicePrincipal(ctx context.Context, method, tool string, args map[string]any) (*transport.ServicePrincipal, error) {
	var p transport.ServicePrincipal
	if err := t.jsonTool(ctx, method, tool, args, &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// BindServicePrincipalRole implements transport.ServicePrincipalClient.
func (t *Transport) BindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "BindServicePrincipalRole", "qrdb_service_principal_bind_role", map[string]any{"id": id, "role_id": roleID})
}

// UnbindServicePrincipalRole implements transport.ServicePrincipalClient.
func (t *Transport) UnbindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "UnbindServicePrincipalRole", "qrdb_service_principal_unbind_role", map[string]any{"id": id, "role_id": roleID})
}
