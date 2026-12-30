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

// addProtocolMySQLFlag is a no-op without qrdb_mysql: there is no MySQL
// wire protocol to enable, so "database update-protocol" has no --mysql
// flag on this binary. See database_protocol_mysql_flag.go for the
// qrdb_mysql counterpart.
func addProtocolMySQLFlag(_ *cobra.Command, _ *bool) {}
