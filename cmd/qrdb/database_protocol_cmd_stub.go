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

import "github.com/spf13/cobra"

// addDatabaseUpdateProtocolCmd is a no-op without qrdb_sql: there is no
// MySQL or PostgreSQL wire protocol to configure, so "database
// update-protocol" does not exist on this binary. See
// database_protocol_cmd.go for the qrdb_sql counterpart.
func addDatabaseUpdateProtocolCmd(_ *cobra.Command) {}
