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

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// toolDatabaseSeal defines the qrdb_database_seal tool schema.
func toolDatabaseSeal() mcp.Tool {
	return mcp.NewTool("qrdb_database_seal",
		mcp.WithDescription("Seal the encryption barrier for a database."),
		mcp.WithString("name",
			mcp.Required(),
			mcp.Description("The database name."),
		),
	)
}

// handleDatabaseSeal returns a tool handler that seals a database barrier.
func handleDatabaseSeal(dbSvc service.DatabaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		name := mcp.ParseString(req, "name", "")
		if name == "" {
			return mcp.NewToolResultError("name is required"), nil
		}
		if err := dbSvc.SealDatabase(ctx, name); err != nil {
			return nil, &ToolError{Tool: "qrdb_database_seal", Err: err}
		}
		return mcp.NewToolResultText(`{"sealed":true}`), nil
	}
}

// toolDatabaseUnseal defines the qrdb_database_unseal tool schema.
func toolDatabaseUnseal() mcp.Tool {
	return mcp.NewTool("qrdb_database_unseal",
		mcp.WithDescription("Unseal the encryption barrier for a database using the provided secret. "+
			"A barrier that names a key reference takes no secret: leave it out, and its key provider is asked for the key."),
		mcp.WithString("name",
			mcp.Required(),
			mcp.Description("The database name."),
		),
		withSecretArg("secret", "The unseal secret for the database barrier."),
	)
}

// handleDatabaseUnseal returns a tool handler that unseals a database barrier.
func handleDatabaseUnseal(dbSvc service.DatabaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		name := mcp.ParseString(req, "name", "")
		if name == "" {
			return mcp.NewToolResultError("name is required"), nil
		}
		secret, err := secretArg(req, "secret")
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_database_unseal", Err: err}
		}
		defer secure.Wipe(secret)
		creds, err := seal.CredentialsFor(ctx, secret)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_database_unseal", Err: err}
		}
		defer seal.DestroyCredentials(creds)
		if err := dbSvc.UnsealDatabase(ctx, name, creds); err != nil {
			return nil, &ToolError{Tool: "qrdb_database_unseal", Err: err}
		}
		return mcp.NewToolResultText(`{"unsealed":true}`), nil
	}
}

// toolDatabaseBarrierStatus defines the qrdb_database_barrier_status tool schema.
func toolDatabaseBarrierStatus() mcp.Tool {
	return mcp.NewTool("qrdb_database_barrier_status",
		mcp.WithDescription("Return the encryption-barrier status (sealed state, strategy, and how the last request to its key provider ended) for a database."),
		mcp.WithString("name",
			mcp.Required(),
			mcp.Description("The database name."),
		),
	)
}

// handleDatabaseBarrierStatus returns a tool handler that reports a database
// barrier's status.
func handleDatabaseBarrierStatus(dbSvc service.DatabaseServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		name := mcp.ParseString(req, "name", "")
		if name == "" {
			return mcp.NewToolResultError("name is required"), nil
		}
		st, err := dbSvc.DatabaseBarrierStatus(ctx, name)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_database_barrier_status", Err: err}
		}
		return marshalToolResult("qrdb_database_barrier_status", st)
	}
}
