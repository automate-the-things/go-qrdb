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

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// sqlTools returns the MCP tool registrations for ad-hoc SQL query
// execution.
func sqlTools(svc service.SQLServicer) []serverTool {
	return []serverTool{
		{Tool: toolSQLQuery(), Perm: permission.KVRange, Handler: handleSQLQuery(svc)},
	}
}

// toolSQLQuery defines the qrdb_sql_query tool schema.
func toolSQLQuery() mcp.Tool {
	return mcp.NewTool("qrdb_sql_query",
		mcp.WithDescription("Execute an ad-hoc SQL query against a named database and return the result set."),
		mcp.WithString("query",
			mcp.Required(),
			mcp.Description("The SQL query to execute."),
		),
		mcp.WithString("database",
			mcp.Required(),
			mcp.Description("The database name to query."),
		),
	)
}

// handleSQLQuery returns a tool handler that delegates to svc.Execute.
// Mirrors the REST POST /sql/query and gRPC/QUIC SQLQuery handlers.
func handleSQLQuery(svc service.SQLServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		query := mcp.ParseString(req, "query", "")
		if query == "" {
			return nil, &ToolError{Tool: "qrdb_sql_query", Err: &service.SQLEmptyQueryError{}}
		}
		database := mcp.ParseString(req, "database", "")
		if database == "" {
			return nil, &ToolError{Tool: "qrdb_sql_query", Err: &service.SQLEmptyDatabaseError{}}
		}

		result, err := svc.Execute(ctx, database, query)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_sql_query", Err: err}
		}

		data, jsonErr := json.Marshal(result)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_sql_query", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}
