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
	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// addDatabaseUpdateSQLCmd is a no-op without qrdb_sql: there is no SQL
// engine to configure, so "database update-sql" does not exist on this
// binary. See database_sql_cmd.go for the qrdb_sql counterpart.
func addDatabaseUpdateSQLCmd(_ *cobra.Command) {}

// addDatabaseCreateSQLFlags registers no flags without qrdb_sql and returns
// a no-op apply function, so "database create" has no --sql-concurrency
// flag on this binary. See database_sql_cmd.go for the qrdb_sql
// counterpart.
func addDatabaseCreateSQLFlags(_ *cobra.Command) func(*transport.CreateDatabaseRequest) {
	return func(*transport.CreateDatabaseRequest) {}
}
