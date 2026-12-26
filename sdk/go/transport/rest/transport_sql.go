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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertions.
var (
	_ transport.SQLClient   = (*Transport)(nil)
	_ transport.SQLProvider = (*Transport)(nil)
)

// sqlQueryRequest is the JSON payload for POST /v1/sql/query.
type sqlQueryRequest struct {
	Query    string `json:"query"`
	Database string `json:"database"`
}

// Query executes an ad-hoc SQL query against a named database. Maps to
// POST /v1/sql/query -- the mount used by the Go database/sql driver and
// this SDK (the TypeScript SDK uses the canonical /sql/query mount; both
// dispatch to the same handler).
func (t *Transport) Query(ctx context.Context, database, query string) (*transport.SQLQueryResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var result transport.SQLQueryResult
	req := sqlQueryRequest{Query: query, Database: database}
	if err := t.postJSONDecode(ctx, "Query", "/v1/sql/query", req, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// SQLClient returns the REST transport itself, which implements
// transport.SQLClient directly.
func (t *Transport) SQLClient() transport.SQLClient {
	return t
}
