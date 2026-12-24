//go:build !qrdb_pgsql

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

// registerPgSQLFlags is a no-op without qrdb_pgsql: there is no
// PostgreSQL wire protocol server to configure, so --enable-pgsql and
// --pgsql-port do not exist on this binary. See start_pgsql_flags.go for
// the qrdb_pgsql counterpart.
func registerPgSQLFlags(_ *cobra.Command, _ *startFlags) {}

// appendPgSQLListener is a no-op without qrdb_pgsql: there is no PostgreSQL
// listener to bind to --host, so it does not appear in that flag's help
// text. See start_pgsql_flags.go for the qrdb_pgsql counterpart.
func appendPgSQLListener(protocols []string) []string { return protocols }
