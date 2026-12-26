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
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// MCP tool names of the credential lifecycle verbs.
const (
	toolNameCredentialSoftDelete      = "qrdb_credential_soft_delete"
	toolNameCredentialUndelete        = "qrdb_credential_undelete"
	toolNameCredentialDestroyVersions = "qrdb_credential_destroy_versions"
	toolNameCredentialSetMetadata     = "qrdb_credential_set_metadata"
	toolNameCredentialDescribe        = "qrdb_credential_describe"
)

// credentialLifecycleTools are the credential lifecycle tools, under the same
// permissions as the transport verbs they mirror.
func credentialLifecycleTools(svc service.CredentialServicer) []serverTool {
	return []serverTool{
		{Tool: toolCredentialNameOnly(toolNameCredentialSoftDelete,
			"Soft-delete a credential: mark it deleted and keep every version. Reads are refused until it is undeleted or stored again."),
			Perm: permission.CredentialsDelete, Handler: handleCredentialLifecycle(svc, toolNameCredentialSoftDelete)},
		{Tool: toolCredentialNameOnly(toolNameCredentialUndelete,
			"Make a soft-deleted credential live again."),
			Perm: permission.CredentialsDelete, Handler: handleCredentialLifecycle(svc, toolNameCredentialUndelete)},
		{Tool: toolCredentialDestroyVersions(), Perm: permission.CredentialsDelete,
			Handler: handleCredentialLifecycle(svc, toolNameCredentialDestroyVersions)},
		{Tool: toolCredentialSetMetadata(), Perm: permission.CredentialsStore,
			Handler: handleCredentialLifecycle(svc, toolNameCredentialSetMetadata)},
		{Tool: toolCredentialNameOnly(toolNameCredentialDescribe,
			"Describe a credential: its current version, delete and destroy state and metadata. No value is returned."),
			Perm: permission.CredentialsListVersions, Handler: handleCredentialLifecycle(svc, toolNameCredentialDescribe)},
	}
}

// toolCredentialNameOnly defines a lifecycle tool whose one argument is the
// credential name.
func toolCredentialNameOnly(name, description string) mcp.Tool {
	return mcp.NewTool(name,
		mcp.WithDescription(description),
		mcp.WithString("name", mcp.Required(), mcp.Description("The credential name.")),
	)
}

func toolCredentialDestroyVersions() mcp.Tool {
	return mcp.NewTool(toolNameCredentialDestroyVersions,
		mcp.WithDescription("Destroy credential versions: wipe their data and keep their numbers as tombstones. With no versions, every retained version is destroyed."),
		mcp.WithString("name", mcp.Required(), mcp.Description("The credential name.")),
		mcp.WithArray("versions",
			mcp.Description("Version numbers to destroy. Empty destroys every retained version."),
			mcp.WithNumberItems(),
		),
	)
}

func toolCredentialSetMetadata() mcp.Tool {
	return mcp.NewTool(toolNameCredentialSetMetadata,
		mcp.WithDescription("Replace a credential's metadata (string keys and values). An empty object clears it."),
		mcp.WithString("name", mcp.Required(), mcp.Description("The credential name.")),
		mcp.WithObject("metadata", mcp.Description("The metadata, a map of string to string.")),
	)
}

// lifecycleKnownArgs is, per lifecycle tool, the argument names it accepts.
// Any other name is refused before decoding, so a misspelled selector such as
// "version" on the destroy tool never reaches the service as "no versions",
// which would destroy every retained version.
var lifecycleKnownArgs = map[string]map[string]struct{}{
	toolNameCredentialSoftDelete:      {"name": {}},
	toolNameCredentialUndelete:        {"name": {}},
	toolNameCredentialDestroyVersions: {"name": {}, "versions": {}},
	toolNameCredentialSetMetadata:     {"name": {}, "metadata": {}},
	toolNameCredentialDescribe:        {"name": {}},
}

// lifecycleArgs is the decoded argument set of every lifecycle tool.
type lifecycleArgs struct {
	Name     string            `json:"name"`
	Versions []uint64          `json:"versions"`
	Metadata map[string]string `json:"metadata"`
}

// handleCredentialLifecycle serves the lifecycle tool named tool.
func handleCredentialLifecycle(svc service.CredentialServicer, tool string) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if err := wire.RejectUnknownArgs(tool, req.GetArguments(), lifecycleKnownArgs[tool]); err != nil {
			return mcp.NewToolResultError("invalid arguments: " + err.Error()), nil
		}
		raw, err := json.Marshal(req.GetArguments())
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		var args lifecycleArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return mcp.NewToolResultError("invalid arguments: " + err.Error()), nil
		}
		if args.Name == "" {
			return mcp.NewToolResultError("name is required"), nil
		}
		lc, err := service.CredentialLifecycle(svc)
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		switch tool {
		case toolNameCredentialSoftDelete:
			err = lc.CredentialSoftDelete(ctx, args.Name)
		case toolNameCredentialUndelete:
			err = lc.CredentialUndelete(ctx, args.Name)
		case toolNameCredentialDestroyVersions:
			err = lc.CredentialDestroyVersions(ctx, args.Name, args.Versions...)
		case toolNameCredentialSetMetadata:
			err = lc.CredentialSetMetadata(ctx, args.Name, args.Metadata)
		case toolNameCredentialDescribe:
			return describeCredentialResult(ctx, lc, args.Name)
		}
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return mcp.NewToolResultText("ok"), nil
	}
}

// describeCredentialResult returns name's description as the JSON of
// transport.CredentialDescribeResponse.
func describeCredentialResult(ctx context.Context, lc service.CredentialLifecycleServicer, name string) (*mcp.CallToolResult, error) {
	info, err := lc.CredentialDescribe(ctx, name)
	if err != nil {
		return nil, &ToolError{Tool: toolNameCredentialDescribe, Err: err}
	}
	resp := transport.CredentialDescribeResponse{
		Name:           info.Name,
		CurrentVersion: info.CurrentVersion,
		Destroyed:      info.Destroyed,
		Metadata:       info.Metadata,
	}
	if !info.DeletedAt.IsZero() {
		at := info.DeletedAt.UTC()
		resp.DeletedAt = &at
	}
	data, err := json.Marshal(resp)
	if err != nil {
		return nil, &ToolError{Tool: toolNameCredentialDescribe, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}
