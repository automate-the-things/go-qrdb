//go:build qrdb_sql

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

package main

import (
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SQLQueryResult holds the result of a SQL query execution. The alias keeps
// the Wails IPC surface name stable (columns/rows/rowCount/duration).
type SQLQueryResult = transport.SQLQueryResult

// SQLBinding exposes SQL query execution to the Wails frontend over the
// active connection's SDK SQL client, on whichever transport it uses.
type SQLBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewSQLBinding creates a new SQLBinding.
func NewSQLBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *SQLBinding {
	return &SQLBinding{logger: log, conn: conn}
}

// Execute runs a SQL query against the named database and returns the
// results.
func (b *SQLBinding) Execute(query string, dbName string) (*SQLQueryResult, error) {
	b.logger.Debug("Execute called", "query", query, "database", dbName)

	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Execute failed", "error", err)
		return nil, err
	}

	result, err := cl.SQL().Query(context.Background(), dbName, query)
	if err != nil {
		b.logger.Error("Execute failed", "query", query, "error", err)
		return nil, &SQLExecutionError{Query: query, Err: err}
	}

	b.logger.Debug("Execute completed", "rowCount", result.RowCount, "duration", result.Duration)
	return result, nil
}
