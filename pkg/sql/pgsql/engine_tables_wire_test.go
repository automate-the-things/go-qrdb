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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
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

// startEngineTablesServer starts a PostgreSQL server whose database serves
// collections, which may be nil.
func startEngineTablesServer(t *testing.T, collections service.CollectionServicer) *Server {
	t.Helper()
	hs, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	hs.CollectionSvc = collections
	srv := NewServer(&mockKVService{}, nil, "127.0.0.1:0",
		WithDatabaseName("qrdb"),
		WithServiceRegistry(hs.Registry),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)
	return srv
}

// oneDocumentCollections is a collection service whose every collection holds
// one document.
type oneDocumentCollections struct {
	*sqltest.FakeCollectionService
}

// ListDocuments implements service.CollectionServicer.
func (oneDocumentCollections) ListDocuments(context.Context, *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
	return &service.ListDocumentsResponse{Documents: []service.GetDocumentResponse{
		{ID: 7, Document: map[string]interface{}{"note": "kept"}},
	}}, nil
}

// TestPGWire_CollectionUnderEngineTableName proves over a PostgreSQL
// connection that a collection holding a withdrawn engine table's name stays
// listed and readable, that listing it fails no information_schema view, and
// that a name nothing holds is still refused.
func TestPGWire_CollectionUnderEngineTableName(t *testing.T) {
	srv := startEngineTablesServer(t, oneDocumentCollections{&sqltest.FakeCollectionService{
		Infos: []service.CollectionInfo{{Name: "qrdb_ts_metrics", Database: "qrdb", Schema: map[string]string{"note": "VARCHAR"}}},
	}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	conn, err := pgx.Connect(ctx, "postgres://qrdb@"+srv.Addr()+"/qrdb?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	for stmt, want := range map[string][]string{
		"SHOW TABLES": {"kv", "qrdb_ts_metrics"},
		"SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'qrdb_%'": {"qrdb_ts_metrics"},
		"SELECT note FROM qrdb_ts_metrics":                                                {"kept"},
	} {
		rows, err := conn.Query(ctx, stmt)
		require.NoError(t, err, stmt)
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err, stmt)
		assert.ElementsMatch(t, want, got, stmt)
	}

	_, err = conn.Exec(ctx, "SELECT * FROM qrdb_ts_datapoints")
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, "0A000", pgErr.Code)
}

// TestPGWire_EngineTablesWithdrawn proves over a PostgreSQL connection, with
// the extended and the simple query protocol, that no listing names an engine
// table, that every statement on one is refused as feature_not_supported
// (0A000), never answered with no rows, and that no user table can take one
// of the names (42939). The statements include one for each kind of DDL the
// PostgreSQL layer rewrites from the catalog before the engine sees it, and
// parameterized ones, whose parameter types it reads there.
func TestPGWire_EngineTablesWithdrawn(t *testing.T) {
	srv := startEngineTablesServer(t, nil)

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

			refused := func(t *testing.T, stmt, code string, args ...any) string {
				t.Helper()
				rows, err := conn.Query(ctx, stmt, append([]any{mode}, args...)...)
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
						"TRUNCATE TABLE " + tbl.name,
						"DROP TABLE " + tbl.name + " CASCADE",
						"COMMENT ON COLUMN " + tbl.name + ".name IS 'example'",
						"ALTER TABLE " + tbl.name + " ALTER COLUMN name SET NOT NULL",
						"ALTER TABLE " + tbl.name + " ALTER COLUMN name DROP NOT NULL",
						"ALTER TABLE " + tbl.name + " ALTER COLUMN name TYPE bigint",
						"ALTER TABLE " + tbl.name + " ALTER COLUMN name SET DEFAULT 'x'",
						"ALTER TABLE " + tbl.name + " DROP CONSTRAINT name_key",
						"ALTER TABLE " + tbl.name + " ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY",
						"CREATE INDEX name_idx ON " + tbl.name + " (name)",
					} {
						t.Run(stmt, func(t *testing.T) {
							message := refused(t, stmt, "0A000")
							assert.Contains(t, message, tbl.name)
							assert.Contains(t, message, "the "+tbl.engine+" engine is not readable over SQL")
						})
					}
					for _, stmt := range []string{
						"SELECT * FROM " + tbl.name + " WHERE name = $1",
						"INSERT INTO " + tbl.name + " (name) VALUES ($1)",
						"UPDATE " + tbl.name + " SET name = $1",
						"DELETE FROM " + tbl.name + " WHERE name = $1",
					} {
						t.Run(stmt, func(t *testing.T) {
							message := refused(t, stmt, "0A000", "x")
							assert.Contains(t, message, tbl.name)
							assert.Contains(t, message, "the "+tbl.engine+" engine is not readable over SQL")
						})
					}
					assert.Contains(t, refused(t, "CREATE TABLE "+tbl.name+" (id BIGINT PRIMARY KEY)", "42939"), tbl.name)
				})
			}
		})
	}
}
