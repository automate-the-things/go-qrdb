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

import (
	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// addDatabaseUpdateProtocolCmd adds the "database update-protocol"
// subcommand to parent. Built only under qrdb_sql: without the SQL engine
// neither the MySQL nor the PostgreSQL wire protocol exists for this
// subcommand to configure. See database_protocol_cmd_stub.go for the
// !qrdb_sql counterpart.
func addDatabaseUpdateProtocolCmd(parent *cobra.Command) {
	parent.AddCommand(newDatabaseUpdateProtocolCmd())
}

// newDatabaseUpdateProtocolCmd creates the "database update-protocol" subcommand.
func newDatabaseUpdateProtocolCmd() *cobra.Command {
	var (
		mysql      bool
		postgresql bool
	)

	cmd := &cobra.Command{
		Use:   "update-protocol <name>",
		Short: "Update wire protocol configuration",
		Long:  "Set the MySQL and PostgreSQL wire protocols of a database. A flag left out turns that protocol off. The etcd setting is not changed.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]
			req := transport.UpdateDatabaseProtocolRequest{
				Name:       name,
				MySQL:      mysql,
				PostgreSQL: postgresql,
			}
			info, err := client.Database().UpdateDatabaseProtocol(cmd.Context(), req)
			if err != nil {
				return err
			}
			return printDatabaseInfo(info)
		},
	}

	addProtocolMySQLFlag(cmd, &mysql)
	addProtocolPgSQLFlag(cmd, &postgresql)

	return cmd
}
