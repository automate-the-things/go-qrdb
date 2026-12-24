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

import "github.com/spf13/cobra"

// registerSQLFlags registers the SQL engine flags. Built only under
// qrdb_sql, so a binary without the tag has no --sql-database flag at all --
// cobra reports "unknown flag" rather than accepting a setting this binary
// has no SQL engine to apply. See start_sql_flags_stub.go for the
// !qrdb_sql counterpart.
func registerSQLFlags(cmd *cobra.Command, f *startFlags) {
	cmd.Flags().StringVar(&f.sqlDatabase, "sql-database", "qrdb", "Default SQL database name")
}
