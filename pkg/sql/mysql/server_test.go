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

//go:build qrdb_mysql

package mysql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"io"
	"log/slog"
	"testing"
	"time"

	sqle "github.com/dolthub/go-mysql-server"
	gmssql "github.com/dolthub/go-mysql-server/sql"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// Mock services
// ---------------------------------------------------------------------------

// mockKVService implements service.KVServicer for unit testing.
type mockKVService struct{}

func (m *mockKVService) Put(_ context.Context, _ string, _ []byte) error { return nil }
func (m *mockKVService) Get(_ context.Context, key string) ([]byte, error) {
	return nil, &service.KeyNotFoundError{Key: key}
}

// PutIfAbsent reports a successful create. This mock keeps no state, so
// there is nothing for the condition to consult.
func (m *mockKVService) PutIfAbsent(_ context.Context, _ string, _ []byte) (bool, error) {
	return true, nil
}

// CompareAndDelete mirrors PutIfAbsent's guard on the release side:
// it removes the key only when the stored value still equals expected.
func (m *mockKVService) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	return false, nil
}
func (m *mockKVService) Delete(_ context.Context, _ string) error           { return nil }
func (m *mockKVService) List(_ context.Context, _ string) ([]string, error) { return nil, nil }
func (m *mockKVService) Scan(_ context.Context, _ string) (map[string][]byte, error) {
	return nil, nil
}
func (m *mockKVService) GetStale(_ context.Context, _ string) ([]byte, error) { return nil, nil }
func (m *mockKVService) ListStale(_ context.Context, _ string) ([]string, error) {
	return nil, nil
}
func (m *mockKVService) ScanStale(_ context.Context, _ string) (map[string][]byte, error) {
	return nil, nil
}
func (m *mockKVService) PutEntity(_ context.Context, _ *service.PutEntityRequest) (*service.PutEntityResponse, error) {
	return nil, nil
}
func (m *mockKVService) GetEntity(_ context.Context, _ *service.GetEntityRequest) (*service.GetEntityResponse, error) {
	return nil, nil
}
func (m *mockKVService) DeleteEntity(_ context.Context, _ *service.DeleteEntityRequest) (*service.DeleteEntityResponse, error) {
	return nil, nil
}
func (m *mockKVService) ListEntities(_ context.Context, _ *service.ListEntitiesRequest) (*service.ListEntitiesResponse, error) {
	return nil, nil
}
func (m *mockKVService) PutWithMode(_ context.Context, _ string, _ []byte, _ writemode.Mode) error {
	return nil
}
func (m *mockKVService) DeleteWithMode(_ context.Context, _ string, _ writemode.Mode) error {
	return nil
}
func (m *mockKVService) GetWithConsistency(_ context.Context, key string, _ consistency.ReadOptions) ([]byte, error) {
	return nil, &service.KeyNotFoundError{Key: key}
}
func (m *mockKVService) ListWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) ([]string, error) {
	return nil, nil
}
func (m *mockKVService) ScanWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return nil, nil
}
func (m *mockKVService) ExistsWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (bool, error) {
	return false, nil
}

// mockAdminService implements service.AdminServicer for unit testing.
type mockAdminService struct{}

func (m *mockAdminService) Health(_ context.Context) (*service.HealthStatus, error) {
	return &service.HealthStatus{Status: "ok", Leader: true}, nil
}
func (m *mockAdminService) Status(_ context.Context) (*service.StatusInfo, error) {
	return &service.StatusInfo{NodeID: "test"}, nil
}
func (m *mockAdminService) Peers(_ context.Context) (*service.PeersInfo, error) {
	return &service.PeersInfo{}, nil
}
func (m *mockAdminService) AddMember(_ context.Context, _, _ uint64, _, _ string) error { return nil }
func (m *mockAdminService) RemoveMember(_ context.Context, _, _ uint64) error           { return nil }
func (m *mockAdminService) RequestSnapshot(_ context.Context, _ uint64) error           { return nil }
func (m *mockAdminService) Drain(_ context.Context) error                               { return nil }
func (m *mockAdminService) Capabilities(_ context.Context) (*capabilities.Capabilities, error) {
	caps := capabilities.Get()
	return &caps, nil
}
func (m *mockAdminService) StartShard(_ context.Context, _ *service.StartShardRequest) error {
	return nil
}
func (m *mockAdminService) StopShard(_ context.Context, _ uint64) error { return nil }
func (m *mockAdminService) GetShardState(_ context.Context, _ uint64) (*service.ShardStateResponse, error) {
	return nil, nil
}
func (m *mockAdminService) GetTopology(_ context.Context) (*service.TopologyResponse, error) {
	return nil, nil
}

func (m *mockAdminService) NodeCompaction(_ context.Context) (*compaction.Policy, error) {
	return nil, nil
}

func (m *mockAdminService) SetNodeCompaction(_ context.Context, _ *compaction.Policy) error {
	return nil
}

// ---------------------------------------------------------------------------
// NewServer tests
// ---------------------------------------------------------------------------

func TestNewServer_DefaultValues(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:3306")

	require.NotNil(t, s)
	assert.Equal(t, "127.0.0.1:3306", s.addr)
	assert.Equal(t, "qrdb", s.dbName)
	assert.NotNil(t, s.logger)
	assert.Nil(t, s.tlsConfig)
	assert.Nil(t, s.authMW)
	assert.Nil(t, s.listener)
	assert.Nil(t, s.mysqlSrv)
	assert.Nil(t, s.sqlEngine)
}

func TestNewServer_MultipleOptions(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS13}
	authz := &mockAuthorizer{}
	mw := authmw.New(authz, authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	logger := slog.Default()

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:3306",
		WithTLS(tlsCfg),
		WithAuthMiddleware(mw),
		WithDatabaseName("custom"),
		WithLogger(logger),
	)

	assert.Equal(t, tlsCfg, s.tlsConfig)
	assert.NotNil(t, s.authMW)
	assert.Equal(t, "custom", s.dbName)
	assert.Equal(t, logger, s.logger)
}

// ---------------------------------------------------------------------------
// Addr tests
// ---------------------------------------------------------------------------

func TestAddr_BeforeStart(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:3306")

	assert.Equal(t, "127.0.0.1:3306", s.Addr())
}

// ---------------------------------------------------------------------------
// Start / Stop lifecycle tests
// ---------------------------------------------------------------------------

func TestStartStop(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	// Use port 0 for ephemeral port allocation.
	s := NewServer(kvSvc, adminSvc, "127.0.0.1:0")

	err := s.Start()
	require.NoError(t, err)

	// Addr should return the resolved address with an actual port.
	addr := s.Addr()
	assert.NotEqual(t, "127.0.0.1:0", addr)
	assert.Contains(t, addr, "127.0.0.1:")

	// The server should have initialized all components.
	assert.NotNil(t, s.sqlEngine)
	assert.NotNil(t, s.mysqlSrv)
	assert.NotNil(t, s.listener)

	// Stop should be clean.
	s.Stop()
}

func TestStop_NilServer(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:0")

	// Stop without Start should not panic.
	s.Stop()
}

func TestStart_InvalidAddress(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	// Bind to an invalid address to force a listen error.
	s := NewServer(kvSvc, adminSvc, "999.999.999.999:99999")

	err := s.Start()
	require.Error(t, err)

	var startErr *ServerStartError
	require.True(t, assert.ErrorAs(t, err, &startErr))
}

// ---------------------------------------------------------------------------
// DefaultDBName constant test
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// WithDatabaseManager option tests
// ---------------------------------------------------------------------------

func TestStartStop_WithDatabaseManager(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	dataDir := t.TempDir()
	mgr := databasetest.NewManager(slog.Default(), dataDir)
	defer func() { _ = mgr.Close() }()

	// Create a database in the manager so the provider has something
	// to serve.
	_, err := mgr.Create(database.DatabaseConfig{
		Name:    "testdb",
		Backend: database.BackendPebble,
	})
	require.NoError(t, err)

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:0", WithDatabaseManager(mgr))

	err = s.Start()
	require.NoError(t, err)

	addr := s.Addr()
	assert.NotEqual(t, "127.0.0.1:0", addr)
	assert.Contains(t, addr, "127.0.0.1:")
	assert.NotNil(t, s.sqlEngine)

	s.Stop()
}

func TestStartStop_WithoutDatabaseManager(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	// No database manager: legacy single-database mode.
	s := NewServer(kvSvc, adminSvc, "127.0.0.1:0")

	err := s.Start()
	require.NoError(t, err)

	assert.NotNil(t, s.sqlEngine)
	assert.Nil(t, s.dbManager)

	s.Stop()
}

// ---------------------------------------------------------------------------
// DefaultDBName constant test
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Phase 9a: WithServiceRegistry / WithCollectionService / WithIndex option
// tests, and Start()-based proof that they reach the provider serving real
// connections rather than merely being accepted and ignored.
// ---------------------------------------------------------------------------

func TestNewServer_WithIndex(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}
	idxSvc := &mockIndexService{}

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:3306", WithIndex(idxSvc))

	require.NotNil(t, s.indexSvc)
	assert.Same(t, idxSvc, s.indexSvc)
}

// mockIndexService is a minimal service.IndexServicer stand-in for option
// assignment tests; no method on it is ever invoked.
type mockIndexService struct {
	service.IndexServicer
}

// runSQL executes query against the server's built engine using a
// QRDBSession carrying tenantID, mirroring exactly what a real MySQL
// connection's session carries (see auth.go newSessionBuilder) and what
// pkg/sql/query's run() does for the ad-hoc surface. It returns the result
// column names and materialized rows, failing t immediately on error.
func runSQL(t *testing.T, eng *sqle.Engine, dbName, tenantID, query string) ([]string, []gmssql.Row) {
	t.Helper()
	sess := provider.NewSession(gmssql.NewBaseSessionWithVariables(eng.Variables()), &auth.Identity{Subject: "test", TenantID: tenantID})
	sqlCtx := gmssql.NewContext(context.Background(), gmssql.WithSession(sess))
	sqlCtx.SetCurrentDatabase(dbName)

	schema, iter, _, err := eng.Query(sqlCtx, query)
	require.NoError(t, err, "query %q", query)
	defer func() { _ = iter.Close(sqlCtx) }()

	columns := make([]string, len(schema))
	for i, col := range schema {
		columns[i] = col.Name
	}

	var rows []gmssql.Row
	for {
		row, rerr := iter.Next(sqlCtx)
		if rerr == io.EOF {
			break
		}
		require.NoError(t, rerr, "query %q", query)
		rows = append(rows, row)
	}
	return columns, rows
}

// TestStartStop_WithServiceRegistry_ResolvesRelationalTable proves that
// WithServiceRegistry actually reaches the provider serving connections --
// not just that the option is accepted -- by creating a relational table
// through a REAL service.TableService and then reading it back through a
// query run against the server's built engine exactly as a real MySQL
// client's SELECT would be.
func TestStartStop_WithServiceRegistry_ResolvesRelationalTable(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	dataDir := t.TempDir()
	mgr := databasetest.NewManager(slog.Default(), dataDir)
	defer func() { _ = mgr.Close() }()

	// Owned by the tenant the query runs as: a session sees only its own
	// tenant's databases.
	_, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme",
		Name:     "testdb",
		Backend:  database.BackendPebble,
		Protocol: database.ProtocolConfig{MySQL: true},
	})
	require.NoError(t, err)

	h := sqltest.NewHarness()
	h.CreateTable(context.Background(), "testdb", "widgets", []service.ColumnDef{
		{Name: "id", Type: "INT"},
	})

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:0",
		WithDatabaseManager(mgr),
		WithServiceRegistry(h.Registry),
	)

	require.NoError(t, s.Start())
	defer s.Stop()

	columns, rows := runSQL(t, s.sqlEngine, "testdb", "acme", "SELECT * FROM widgets")
	assert.Equal(t, []string{"id"}, columns)
	assert.Empty(t, rows)
}

// TestStartStop_WithCollectionService_ListsCollection proves that
// WithCollectionService reaches the provider serving connections: a
// collection registered on a FakeCollectionService is visible through
// SHOW TABLES against the server's built engine.
func TestStartStop_WithCollectionService_ListsCollection(t *testing.T) {
	kvSvc := &mockKVService{}
	adminSvc := &mockAdminService{}

	dataDir := t.TempDir()
	mgr := databasetest.NewManager(slog.Default(), dataDir)
	defer func() { _ = mgr.Close() }()

	// Owned by the tenant the query runs as: a session sees only its own
	// tenant's databases.
	_, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme",
		Name:     "testdb",
		Backend:  database.BackendPebble,
		Protocol: database.ProtocolConfig{MySQL: true},
	})
	require.NoError(t, err)

	collSvc := &sqltest.FakeCollectionService{
		Infos: []service.CollectionInfo{{Name: "documents", Database: "testdb"}},
	}

	s := NewServer(kvSvc, adminSvc, "127.0.0.1:0",
		WithDatabaseManager(mgr),
		WithCollectionService(collSvc),
	)

	require.NoError(t, s.Start())
	defer s.Stop()

	_, rows := runSQL(t, s.sqlEngine, "testdb", "acme", "SHOW TABLES")
	var names []string
	for _, row := range rows {
		names = append(names, gmssqlRowString(row))
	}
	assert.Contains(t, names, "documents")
}

// collectionWithCapital serves database "qrdb" over a real store holding one
// document collection, Orders, with one document of kind "seed".
func collectionWithCapital(t *testing.T) (*sqltest.Harness, *service.CollectionService) {
	t.Helper()
	h, closeFn, err := sqltest.NewLockingHarness()
	require.NoError(t, err)
	t.Cleanup(closeFn)
	collections := service.NewCollectionService(h.KVSvc).WithSequenceService(h.SeqSvc)
	h.CollectionSvc = collections

	ctx := context.Background()
	_, err = collections.CreateCollection(ctx, &service.CreateCollectionRequest{Name: "Orders", Database: "qrdb"})
	require.NoError(t, err)
	_, err = collections.InsertDocument(ctx, &service.InsertDocumentRequest{
		Collection: "Orders", Database: "qrdb", Document: map[string]interface{}{"kind": "seed"},
	})
	require.NoError(t, err)
	return h, collections
}

// assertCollectionWrites inserts, updates and deletes document 42 through SQL
// under the given spelling of the table name, and checks after each statement
// what the collection service holds under the stored name, Orders.
func assertCollectionWrites(ctx context.Context, t *testing.T, collections *service.CollectionService, exec func(string) error, table string) {
	t.Helper()
	stored := &service.GetDocumentRequest{Collection: "Orders", Database: "qrdb", ID: 42}

	require.NoError(t, exec("INSERT INTO "+table+" (_id, kind) VALUES (42, 'new')"))
	doc, err := collections.GetDocument(ctx, stored)
	require.NoError(t, err)
	assert.Equal(t, "new", doc.Document["kind"])

	require.NoError(t, exec("UPDATE "+table+" SET kind = 'changed' WHERE _id = 42"))
	doc, err = collections.GetDocument(ctx, stored)
	require.NoError(t, err)
	assert.Equal(t, "changed", doc.Document["kind"])

	require.NoError(t, exec("DELETE FROM "+table+" WHERE _id = 42"))
	_, err = collections.GetDocument(ctx, stored)
	var gone *service.CollectionDocumentNotFoundError
	require.ErrorAs(t, err, &gone)

	list, err := collections.ListCollections(ctx, &service.ListCollectionsRequest{Database: "qrdb"})
	require.NoError(t, err)
	require.Len(t, list.Collections, 1, "a write must not create a collection")
	assert.Equal(t, "Orders", list.Collections[0].Name)
	assert.EqualValues(t, 1, list.Collections[0].DocumentCount)
}

// mysqlClient serves h over the MySQL protocol and returns a client connected
// to its database "qrdb".
func mysqlClient(t *testing.T, h *sqltest.Harness) *sql.DB {
	t.Helper()
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithDatabaseName("qrdb"),
		WithServiceRegistry(h.Registry),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	require.NoError(t, srv.Start())
	t.Cleanup(srv.Stop)
	cfg := gomysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = srv.Addr()
	cfg.User = "qrdb"
	cfg.DBName = "qrdb"
	cfg.AllowNativePasswords = true
	cfg.Timeout = 30 * time.Second
	db, err := sql.Open("mysql", cfg.FormatDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestMySQLWire_CreateTableOverCollectionWithCapital pins that a table created
// under the name of a collection is the one later statements open, and that
// the collection keeps its document and opens again once the table is dropped.
func TestMySQLWire_CreateTableOverCollectionWithCapital(t *testing.T) {
	h, collections := collectionWithCapital(t)
	db := mysqlClient(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	for _, stmt := range []string{
		"CREATE TABLE Orders (id INT PRIMARY KEY, total INT)",
		"INSERT INTO Orders (id, total) VALUES (1, 5)",
	} {
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	var total int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT total FROM Orders").Scan(&total))
	assert.Equal(t, 5, total)

	list, err := collections.ListCollections(ctx, &service.ListCollectionsRequest{Database: "qrdb"})
	require.NoError(t, err)
	require.Len(t, list.Collections, 1)
	assert.EqualValues(t, 1, list.Collections[0].DocumentCount)

	_, err = db.ExecContext(ctx, "DROP TABLE Orders")
	require.NoError(t, err)
	var kind string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT kind FROM Orders").Scan(&kind))
	assert.Equal(t, "seed", kind)
}

// TestMySQLWire_CollectionNameWithCapital drives a collection whose name has
// a capital letter through a MySQL client: it is listed, it is read and
// written under any spelling of its name, and information_schema, which opens
// every listed table, answers.
func TestMySQLWire_CollectionNameWithCapital(t *testing.T) {
	h, collections := collectionWithCapital(t)
	db := mysqlClient(t, h)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	column := func(t *testing.T, query string) []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, query)
		require.NoError(t, err, query)
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var value string
			require.NoError(t, rows.Scan(&value))
			got = append(got, value)
		}
		require.NoError(t, rows.Err(), query)
		return got
	}

	t.Run("listed", func(t *testing.T) {
		assert.Contains(t, column(t, "SHOW TABLES"), "Orders")
	})
	for _, name := range []string{"Orders", "`Orders`", "orders", "ORDERS"} {
		t.Run("read as "+name, func(t *testing.T) {
			assert.Equal(t, []string{"seed"}, column(t, "SELECT kind FROM "+name))
		})
	}
	t.Run("information_schema", func(t *testing.T) {
		assert.Equal(t, []string{"Orders"}, column(t,
			"SELECT table_name FROM information_schema.tables WHERE table_schema = 'qrdb' AND table_name = 'Orders'"))
		assert.Equal(t, []string{"_id", "kind"}, column(t,
			"SELECT column_name FROM information_schema.columns WHERE table_schema = 'qrdb' AND table_name = 'Orders' ORDER BY ordinal_position"))
	})
	for _, name := range []string{"Orders", "orders"} {
		t.Run("written as "+name, func(t *testing.T) {
			assertCollectionWrites(ctx, t, collections, func(stmt string) error {
				_, err := db.ExecContext(ctx, stmt)
				return err
			}, name)
		})
	}

	t.Run("beside a lower-case twin", func(t *testing.T) {
		_, err := collections.CreateCollection(ctx, &service.CreateCollectionRequest{Name: "orders", Database: "qrdb"})
		require.NoError(t, err)
		_, err = collections.InsertDocument(ctx, &service.InsertDocumentRequest{
			Collection: "orders", Database: "qrdb", Document: map[string]interface{}{"kind": "twin"},
		})
		require.NoError(t, err)

		_, err = db.ExecContext(ctx, "UPDATE Orders SET kind = 'mine'")
		require.NoError(t, err)
		assert.Equal(t, []string{"mine"}, column(t, "SELECT kind FROM Orders"))
		assert.Equal(t, []string{"twin"}, column(t, "SELECT kind FROM orders"))
		_, err = db.ExecContext(ctx, "DELETE FROM Orders")
		require.NoError(t, err)
		assert.Empty(t, column(t, "SELECT kind FROM Orders"))
		assert.Equal(t, []string{"twin"}, column(t, "SELECT kind FROM orders"))
	})
}

// gmssqlRowString extracts the first (and only) column of a SHOW TABLES
// result row as a string.
func gmssqlRowString(row gmssql.Row) string {
	if len(row) == 0 {
		return ""
	}
	s, _ := row[0].(string)
	return s
}

// CompareAndSwap satisfies the guarded-swap half of the interface (go-qrdb#56).
func (*mockKVService) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return false, nil
}

// ListAll mirrors List on this double: it applies no internal-key guard,
// so the filtered and unfiltered enumerations are the same call.
func (m *mockKVService) ListAll(a0 context.Context, a1 string) ([]string, error) {
	return m.List(a0, a1)
}
