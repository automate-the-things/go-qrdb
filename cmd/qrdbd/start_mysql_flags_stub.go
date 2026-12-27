//go:build !qrdb_mysql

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

// registerMySQLFlags is a no-op without qrdb_mysql: there is no MySQL
// wire protocol server to configure, so --enable-mysql and --mysql-port
// do not exist on this binary. See start_mysql_flags.go for the
// qrdb_mysql counterpart.
func registerMySQLFlags(_ *cobra.Command, _ *startFlags) {}

// appendMySQLListener is a no-op without qrdb_mysql: there is no MySQL
// listener to bind to --host, so it does not appear in that flag's help
// text. See start_mysql_flags.go for the qrdb_mysql counterpart.
func appendMySQLListener(protocols []string) []string { return protocols }
