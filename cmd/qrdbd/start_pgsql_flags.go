//go:build qrdb_pgsql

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

// registerPgSQLFlags registers the PostgreSQL wire protocol flags. Built
// only under qrdb_pgsql, so a binary without the tag has no --enable-pgsql
// or --pgsql-port flag at all -- cobra reports "unknown flag" rather than
// accepting a setting this binary can never serve. See
// start_pgsql_flags_stub.go for the !qrdb_pgsql counterpart.
func registerPgSQLFlags(cmd *cobra.Command, f *startFlags) {
	cmd.Flags().BoolVar(&f.enablePgSQL, "enable-pgsql", false, "Enable PostgreSQL wire protocol server")
	cmd.Flags().IntVar(&f.pgsqlPort, "pgsql-port", 5432, "PostgreSQL wire protocol server port")
}

// appendPgSQLListener appends "PgSQL" to protocols. Built only under
// qrdb_pgsql, so --host's help text lists it only on a binary that actually
// binds a PostgreSQL listener to that host. See start_pgsql_flags_stub.go
// for the !qrdb_pgsql counterpart.
func appendPgSQLListener(protocols []string) []string {
	return append(protocols, "PgSQL")
}
