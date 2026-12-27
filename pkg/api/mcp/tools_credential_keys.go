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

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// MCP tool names of the credential data-key verbs.
const (
	toolNameCredentialRewrapKey = "qrdb_credential_rewrap_key"
	toolNameCredentialKeyStatus = "qrdb_credential_key_status"
)

// credentialKeyTools are the credential data-key tools. They take no
// argument: no key and no wrapper is taken from a caller.
func credentialKeyTools(svc service.CredentialServicer) []serverTool {
	return []serverTool{
		{Tool: mcp.NewTool(toolNameCredentialRewrapKey, mcp.WithDescription(
			"Wrap the key that seals credentials at rest again for the node that serves the call, with the key wrapper the node was started with. System tenant only.")),
			Perm: permission.CredentialsRewrapKey,
			Handler: func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return rewrapCredentialKeyTool(ctx, svc, req)
			}},
		{Tool: mcp.NewTool(toolNameCredentialKeyStatus, mcp.WithDescription(
			"List each member's wrapping of the key that seals credentials at rest: the wrapper's name and the time. No key material is returned. System tenant only.")),
			Perm: permission.CredentialsKeyStatus,
			Handler: func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return credentialKeyStatusTool(ctx, svc, req)
			}},
	}
}

func rewrapCredentialKeyTool(ctx context.Context, svc service.CredentialServicer, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if err := wire.RejectUnknownArgs(toolNameCredentialRewrapKey, req.GetArguments(), nil); err != nil {
		return mcp.NewToolResultError("invalid arguments: " + err.Error()), nil
	}
	ks, err := service.CredentialKeys(svc)
	if err != nil {
		return nil, &ToolError{Tool: toolNameCredentialRewrapKey, Err: err}
	}
	if err := ks.RewrapCredentialKey(ctx); err != nil {
		return nil, &ToolError{Tool: toolNameCredentialRewrapKey, Err: err}
	}
	return mcp.NewToolResultText("ok"), nil
}

// credentialKeyStatusTool returns the status as the JSON of
// transport.CredentialKeyStatusResponse.
func credentialKeyStatusTool(ctx context.Context, svc service.CredentialServicer, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if err := wire.RejectUnknownArgs(toolNameCredentialKeyStatus, req.GetArguments(), nil); err != nil {
		return mcp.NewToolResultError("invalid arguments: " + err.Error()), nil
	}
	ks, err := service.CredentialKeys(svc)
	if err != nil {
		return nil, &ToolError{Tool: toolNameCredentialKeyStatus, Err: err}
	}
	wrappings, err := ks.CredentialKeyStatus(ctx)
	if err != nil {
		return nil, &ToolError{Tool: toolNameCredentialKeyStatus, Err: err}
	}
	resp := transport.CredentialKeyStatusResponse{Wrappings: make([]transport.CredentialKeyWrapping, 0, len(wrappings))}
	for _, k := range wrappings {
		resp.Wrappings = append(resp.Wrappings, transport.CredentialKeyWrapping{
			ReplicaID: k.ReplicaID,
			TenantID:  k.TenantID,
			Wrapper:   k.Wrapper,
			CreatedAt: k.CreatedAt.UTC(),
		})
	}
	data, err := json.Marshal(resp)
	if err != nil {
		return nil, &ToolError{Tool: toolNameCredentialKeyStatus, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}
