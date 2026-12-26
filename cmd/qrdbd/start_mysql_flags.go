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

// registerMySQLFlags registers the MySQL wire protocol flags. Built only
// under qrdb_mysql, so a binary without the tag has no --enable-mysql or
// --mysql-port flag at all -- cobra reports "unknown flag" rather than
// accepting a setting this binary can never serve. See
// start_mysql_flags_stub.go for the !qrdb_mysql counterpart.
func registerMySQLFlags(cmd *cobra.Command, f *startFlags) {
	cmd.Flags().BoolVar(&f.enableMySQL, "enable-mysql", false, "Enable MySQL wire protocol server")
	cmd.Flags().IntVar(&f.mysqlPort, "mysql-port", 3306, "MySQL wire protocol server port")
}

// appendMySQLListener appends "MySQL" to protocols. Built only under
// qrdb_mysql, so --host's help text lists it only on a binary that actually
// binds a MySQL listener to that host. See start_mysql_flags_stub.go for the
// !qrdb_mysql counterpart.
func appendMySQLListener(protocols []string) []string {
	return append(protocols, "MySQL")
}
