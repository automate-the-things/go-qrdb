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
	"strings"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertions.
var (
	_ transport.RBACProvider  = (*Transport)(nil)
	_ transport.RBACEndpoints = rbacEndpoints{}
)

// RBACClient returns the RBACClient over the server's MCP permission tools.
func (t *Transport) RBACClient() transport.RBACClient {
	return transport.NewRemoteRBACClient(rbacEndpoints{t: t})
}

// rbacEndpoints adapts the MCP transport to transport.RBACEndpoints.
type rbacEndpoints struct {
	t *Transport
}

// ResolvePermissions maps to the qrdb_permissions_resolve tool.
func (e rbacEndpoints) ResolvePermissions(ctx context.Context, req *transport.ResolvePermissionsRequest) (*transport.ResolvePermissionsResponse, error) {
	return e.t.ResolvePermissions(ctx, req)
}

// ListOwnPermissions maps to the qrdb_permissions_own tool.
func (e rbacEndpoints) ListOwnPermissions(ctx context.Context) ([]transport.PermissionInfo, error) {
	if e.t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	text, err := e.t.callTool(ctx, "qrdb_permissions_own", nil)
	if err != nil {
		return nil, err
	}
	var raw struct {
		Permissions []transport.PermissionInfo `json:"permissions"`
	}
	if jsonErr := json.Unmarshal([]byte(text), &raw); jsonErr != nil {
		return nil, &transport.RequestError{Method: "ListOwnPermissions", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return raw.Permissions, nil
}

// ListPermissionCatalog calls the qrdb_permissions_catalog tool
// (permissions:list).
func (e rbacEndpoints) ListPermissionCatalog(ctx context.Context) ([]transport.PermissionInfo, error) {
	if e.t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	text, err := e.t.callTool(ctx, "qrdb_permissions_catalog", nil)
	if err != nil {
		return nil, err
	}
	var raw struct {
		Permissions []transport.PermissionInfo `json:"permissions"`
	}
	if jsonErr := json.Unmarshal([]byte(text), &raw); jsonErr != nil {
		return nil, &transport.RequestError{Method: "ListPermissionCatalog", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return raw.Permissions, nil
}

var _ transport.PermissionProvider = (*Transport)(nil)

// PermissionClient returns a PermissionClient answered from the server's
// permission catalog.
func (t *Transport) PermissionClient() transport.PermissionClient {
	return transport.NewRemotePermissionClient(rbacEndpoints{t: t})
}

// EvaluateAuthorization maps to the qrdb_permissions_authorize tool.
func (e rbacEndpoints) EvaluateAuthorization(ctx context.Context, req *transport.AuthorizeRequest) (*transport.AuthorizeDecision, error) {
	if e.t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	args := map[string]any{"resource": req.Resource, "action": req.Action}
	if id := req.Identity; id != nil {
		args["subject"] = id.Subject
		args["tenant_id"] = id.TenantID
		args["roles"] = strings.Join(id.Roles, ",")
	}
	text, err := e.t.callTool(ctx, "qrdb_permissions_authorize", args)
	if err != nil {
		return nil, err
	}
	var decision transport.AuthorizeDecision
	if jsonErr := json.Unmarshal([]byte(text), &decision); jsonErr != nil {
		return nil, &transport.RequestError{Method: "Authorize", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return &decision, nil
}
