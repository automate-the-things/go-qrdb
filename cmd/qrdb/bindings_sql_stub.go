//go:build !qrdb_sql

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
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SQLQueryResult holds the result of a SQL query execution. The alias keeps
// the Wails IPC surface name stable (columns/rows/rowCount/duration).
type SQLQueryResult = transport.SQLQueryResult

// SQLBinding is a stub that returns FeatureDisabledError for Execute when
// the SQL feature is not compiled in. It preserves the full Wails binding
// surface of the real SQLBinding so callers (EmbeddedServerBinding, the
// desktop GUI bind list) compile unchanged.
type SQLBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewSQLBinding creates a new SQLBinding.
func NewSQLBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *SQLBinding {
	return &SQLBinding{logger: log, conn: conn}
}

// Execute returns a FeatureDisabledError.
func (b *SQLBinding) Execute(_ string, _ string) (*SQLQueryResult, error) {
	return nil, &FeatureDisabledError{Feature: "sql"}
}
