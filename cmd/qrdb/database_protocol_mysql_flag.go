//go:build qrdb_mysql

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

// addProtocolMySQLFlag registers "database update-protocol"'s --mysql flag.
// Built only under qrdb_mysql, so a binary without the tag has no --mysql
// flag on that subcommand at all -- cobra reports "unknown flag" rather
// than accepting a setting this binary can never serve. See
// database_protocol_mysql_flag_stub.go for the !qrdb_mysql counterpart.
func addProtocolMySQLFlag(cmd *cobra.Command, mysql *bool) {
	cmd.Flags().BoolVar(mysql, "mysql", false, "Enable MySQL wire protocol")
}
