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

// addProtocolPgSQLFlag is a no-op without qrdb_pgsql: there is no
// PostgreSQL wire protocol to enable, so "database update-protocol" has no
// --postgresql flag on this binary. See database_protocol_pgsql_flag.go
// for the qrdb_pgsql counterpart.
func addProtocolPgSQLFlag(_ *cobra.Command, _ *bool) {}
