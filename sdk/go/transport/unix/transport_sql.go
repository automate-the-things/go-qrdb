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

package unix

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertions.
var (
	_ transport.SQLClient   = (*Transport)(nil)
	_ transport.SQLProvider = (*Transport)(nil)
)

// Query executes an ad-hoc SQL query against a named database via the
// SQLQuery RPC over the Unix domain socket.
func (t *Transport) Query(ctx context.Context, database, query string) (*transport.SQLQueryResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.SQLQuery(ctx, &pb.SQLQueryRequest{
		Query:    query,
		Database: database,
	})
	if err != nil {
		return nil, mapGRPCError("Query", err)
	}

	return unixProtoToSQLQueryResult(resp), nil
}

// SQLClient returns the Unix transport itself, which implements
// transport.SQLClient directly.
func (t *Transport) SQLClient() transport.SQLClient {
	return t
}

// unixProtoToSQLQueryResult converts a SQLQueryResponse proto to a
// transport SQLQueryResult.
func unixProtoToSQLQueryResult(resp *pb.SQLQueryResponse) *transport.SQLQueryResult {
	rows := make([]map[string]any, len(resp.GetRows()))
	for i, row := range resp.GetRows() {
		values := make(map[string]any, len(row.GetValues()))
		for k, v := range row.GetValues() {
			values[k] = v
		}
		rows[i] = values
	}

	return &transport.SQLQueryResult{
		Columns:  resp.GetColumns(),
		Rows:     rows,
		RowCount: int(resp.GetRowCount()),
		Duration: resp.GetDuration(),
	}
}
