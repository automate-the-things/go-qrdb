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

// addDatabaseUpdateSQLCmd adds the "database update-sql" subcommand to
// parent. Built only under qrdb_sql: without the SQL engine there is no SQL
// concurrency mode for this subcommand to configure. See
// database_sql_cmd_stub.go for the !qrdb_sql counterpart.
func addDatabaseUpdateSQLCmd(parent *cobra.Command) {
	parent.AddCommand(newDatabaseUpdateSQLCmd())
}

// newDatabaseUpdateSQLCmd creates the "database update-sql" subcommand.
func newDatabaseUpdateSQLCmd() *cobra.Command {
	var concurrency string

	cmd := &cobra.Command{
		Use:   "update-sql <name>",
		Short: "Update a database's SQL settings",
		Long: "Update a database's SQL concurrency mode. In pessimistic mode SQL DML takes row " +
			"locks and concurrent writers of a row wait instead of failing at COMMIT; " +
			"SELECT ... FOR UPDATE and FOR SHARE lock in either mode. New transactions " +
			"pick the change up.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			info, err := client.Database().UpdateDatabaseSQL(cmd.Context(), transport.UpdateDatabaseSQLRequest{
				Name: args[0],
				SQL:  &transport.DatabaseSQLConfig{Concurrency: concurrency},
			})
			if err != nil {
				return err
			}
			return printDatabaseInfo(info)
		},
	}

	cmd.Flags().StringVar(&concurrency, "concurrency", "", "SQL concurrency mode (optimistic, pessimistic)")
	_ = cmd.MarkFlagRequired("concurrency")

	return cmd
}

// addDatabaseCreateSQLFlags registers the --sql-concurrency flag on the
// "database create" command and returns a function that applies it to a
// CreateDatabaseRequest. Built only under qrdb_sql. See
// database_sql_cmd_stub.go for the !qrdb_sql counterpart.
func addDatabaseCreateSQLFlags(cmd *cobra.Command) func(*transport.CreateDatabaseRequest) {
	var sqlConcurrency string

	cmd.Flags().StringVar(&sqlConcurrency, "sql-concurrency", "", "The database's SQL concurrency mode (optimistic, pessimistic; defaults to optimistic)")

	return func(req *transport.CreateDatabaseRequest) {
		if sqlConcurrency != "" {
			req.SQL = &transport.DatabaseSQLConfig{Concurrency: sqlConcurrency}
		}
	}
}
