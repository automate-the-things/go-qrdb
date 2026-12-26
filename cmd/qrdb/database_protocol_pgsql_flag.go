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

// addProtocolPgSQLFlag registers "database update-protocol"'s --postgresql
// flag. Built only under qrdb_pgsql, so a binary without the tag has no
// --postgresql flag on that subcommand at all -- cobra reports "unknown
// flag" rather than accepting a setting this binary can never serve. See
// database_protocol_pgsql_flag_stub.go for the !qrdb_pgsql counterpart.
func addProtocolPgSQLFlag(cmd *cobra.Command, postgresql *bool) {
	cmd.Flags().BoolVar(postgresql, "postgresql", false, "Enable PostgreSQL wire protocol")
}
