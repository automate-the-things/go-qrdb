// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build qrdb_pgsql

package pgsql

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
)

// withdrawnEngineTables names each withdrawn engine table and the engine its
// refusal names.
var withdrawnEngineTables = []struct{ name, engine string }{
	{"qrdb_ts_datapoints", "time-series"},
	{"qrdb_ts_metrics", "time-series"},
	{"qrdb_vector_namespaces", "vector"},
	{"qrdb_vector_vectors", "vector"},
}

// TestPGWire_EngineTablesWithdrawn proves over a PostgreSQL connection, with
// the extended and the simple query protocol, that no listing names an engine
// table, that every statement on one is refused as feature_not_supported
// (0A000), never answered with no rows, and that no user table can take one
// of the names (42939).
func TestPGWire_EngineTablesWithdrawn(t *testing.T) {
	hs, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	srv := NewServer(&mockKVService{}, nil, "127.0.0.1:0",
		WithDatabaseName("qrdb"),
		WithServiceRegistry(hs.Registry),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)

	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeSimpleProtocol} {
		t.Run(mode.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			t.Cleanup(cancel)
			conn, err := pgx.Connect(ctx, "postgres://qrdb@"+srv.Addr()+"/qrdb?sslmode=disable")
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close(context.Background()) })

			for _, list := range []string{
				"SHOW TABLES",
				"SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'qrdb_%' OR table_name = 'kv'",
				"SELECT relname FROM pg_catalog.pg_class WHERE relname LIKE 'qrdb_%' OR relname = 'kv'",
			} {
				rows, err := conn.Query(ctx, list, mode)
				require.NoError(t, err, list)
				names, err := pgx.CollectRows(rows, pgx.RowTo[string])
				require.NoError(t, err, list)
				assert.Equal(t, []string{"kv"}, names, list)
			}

			refused := func(t *testing.T, stmt, code string) string {
				t.Helper()
				rows, err := conn.Query(ctx, stmt, mode)
				if err == nil {
					rows.Close()
					err = rows.Err()
				}
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr, "%s: got %v", stmt, err)
				assert.Equal(t, code, pgErr.Code, stmt)
				return pgErr.Message
			}
			for _, tbl := range withdrawnEngineTables {
				t.Run(tbl.name, func(t *testing.T) {
					for _, stmt := range []string{
						"SELECT * FROM " + tbl.name,
						"SELECT COUNT(*) FROM " + tbl.name,
						"INSERT INTO " + tbl.name + " VALUES (1)",
						"DELETE FROM " + tbl.name,
					} {
						message := refused(t, stmt, "0A000")
						assert.Contains(t, message, tbl.name, stmt)
						assert.Contains(t, message, "the "+tbl.engine+" engine is not readable over SQL", stmt)
					}
					assert.Contains(t, refused(t, "CREATE TABLE "+tbl.name+" (id BIGINT PRIMARY KEY)", "42939"), tbl.name)
				})
			}
		})
	}
}
