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

// Compile-time interface assertions.
var (
	_ transport.SQLClient   = (*Transport)(nil)
	_ transport.SQLProvider = (*Transport)(nil)
)

// Query executes an ad-hoc SQL query against a named database via the
// qrdb_sql_query tool. The tool marshals service.SQLQueryResult directly,
// whose JSON tags (columns/rows/rowCount/duration) match transport.SQLQueryResult.
func (t *Transport) Query(ctx context.Context, database, query string) (*transport.SQLQueryResult, error) {
	text, err := t.callTool(ctx, "qrdb_sql_query", map[string]any{
		"query":    query,
		"database": database,
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "Query", Err: err}
	}

	var result transport.SQLQueryResult
	if jsonErr := json.Unmarshal([]byte(text), &result); jsonErr != nil {
		return nil, &transport.RequestError{Method: "Query", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return &result, nil
}

// SQLClient returns the MCP transport itself, which implements
// transport.SQLClient directly.
func (t *Transport) SQLClient() transport.SQLClient {
	return t
}
