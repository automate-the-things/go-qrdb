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

package provider

import (
	"context"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ---------------------------------------------------------------------------
// Provider tests
// ---------------------------------------------------------------------------

func TestNewProvider(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)

	require.NotNil(t, p)
}

func TestProvider_Database_Found(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	db, err := p.Database(ctx, "qrdb")
	require.NoError(t, err)
	require.NotNil(t, db)
	assert.Equal(t, "qrdb", db.Name())
}

func TestProvider_Database_CaseInsensitive(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	tests := []string{"QRDB", "Qrdb", "QrDb", "qRdB"}
	for _, name := range tests {
		t.Run(name, func(t *testing.T) {
			db, err := p.Database(ctx, name)
			require.NoError(t, err)
			assert.Equal(t, "qrdb", db.Name())
		})
	}
}

func TestProvider_Database_NotFound(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	_, err := p.Database(ctx, "nonexistent")
	assert.IsType(t, &DatabaseNotFoundError{}, err)
}

func TestProvider_HasDatabase_True(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("testdb", svc)
	ctx := newTestContext()

	assert.True(t, p.HasDatabase(ctx, "testdb"))
}

func TestProvider_HasDatabase_CaseInsensitive(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("testdb", svc)
	ctx := newTestContext()

	assert.True(t, p.HasDatabase(ctx, "TESTDB"))
	assert.True(t, p.HasDatabase(ctx, "TestDb"))
}

func TestProvider_HasDatabase_False(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("testdb", svc)
	ctx := newTestContext()

	assert.False(t, p.HasDatabase(ctx, "other"))
}

func TestProvider_AllDatabases(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("mydb", svc)
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	require.Len(t, dbs, 1)
	assert.Equal(t, "mydb", dbs[0].Name())
}

// ---------------------------------------------------------------------------
// Database tests
// ---------------------------------------------------------------------------

func TestDatabase_Name(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	assert.Equal(t, "qrdb", db.Name())
}

func TestDatabase_GetTableInsensitive_KV(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "kv", tbl.Name())
}

func TestDatabase_GetTableInsensitive_CaseInsensitive(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	tests := []string{"KV", "Kv", "kV"}
	for _, name := range tests {
		t.Run(name, func(t *testing.T) {
			tbl, found, err := db.GetTableInsensitive(ctx, name)
			require.NoError(t, err)
			assert.True(t, found)
			assert.Equal(t, "kv", tbl.Name())
		})
	}
}

func TestDatabase_GetTableInsensitive_Datapoints(t *testing.T) {
	assertEngineTable(t, "qrdb_ts_datapoints", "timeSeries", &DatapointsTable{})
}

func TestDatabase_GetTableInsensitive_Metrics(t *testing.T) {
	assertEngineTable(t, "qrdb_ts_metrics", "timeSeries", &MetricsTable{})
}

func TestDatabase_GetTableInsensitive_Namespaces(t *testing.T) {
	assertEngineTable(t, "qrdb_vector_namespaces", "vector", &NamespacesTable{})
}

func TestDatabase_GetTableInsensitive_Vectors(t *testing.T) {
	assertEngineTable(t, "qrdb_vector_vectors", "vector", &VectorsTable{})
}

func TestDatabase_GetTableInsensitive_CaseInsensitive_AllTables(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	tests := []struct {
		input    string
		expected string
		feature  string
	}{
		{"QRDB_TS_DATAPOINTS", "qrdb_ts_datapoints", "timeSeries"},
		{"Qrdb_Ts_Datapoints", "qrdb_ts_datapoints", "timeSeries"},
		{"QRDB_TS_METRICS", "qrdb_ts_metrics", "timeSeries"},
		{"Qrdb_Ts_Metrics", "qrdb_ts_metrics", "timeSeries"},
		{"QRDB_VECTOR_NAMESPACES", "qrdb_vector_namespaces", "vector"},
		{"Qrdb_Vector_Namespaces", "qrdb_vector_namespaces", "vector"},
		{"QRDB_VECTOR_VECTORS", "qrdb_vector_vectors", "vector"},
		{"Qrdb_Vector_Vectors", "qrdb_vector_vectors", "vector"},
	}
	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			tbl, found, err := db.GetTableInsensitive(ctx, tc.input)
			require.NoError(t, err)
			if !capabilities.Has(tc.feature) {
				assert.False(t, found, "engine %s is not compiled in", tc.feature)
				return
			}
			require.True(t, found)
			assert.Equal(t, tc.expected, tbl.Name())
		})
	}
}

func TestDatabase_GetTableInsensitive_NotFound(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	tbl, found, err := db.GetTableInsensitive(ctx, "nonexistent")
	require.NoError(t, err)
	assert.False(t, found)
	assert.Nil(t, tbl)
}

func TestDatabase_GetTableInsensitive_WithSession(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}

	base := sqle.NewBaseSession()
	identity := &auth.Identity{
		Subject:  "alice",
		TenantID: "acme",
	}
	sess := NewSession(base, identity)
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	kvTbl, ok := tbl.(*KVTable)
	require.True(t, ok)
	assert.Equal(t, tenant.ComposeNamespace("acme", "qrdb"), kvTbl.prefix)
}

func TestDatabase_GetTableInsensitive_WithoutSession(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	kvTbl, ok := tbl.(*KVTable)
	require.True(t, ok)
	assert.Equal(t, tenant.ComposeNamespace("system", "qrdb"), kvTbl.prefix)
}

func TestDatabase_GetTableNames(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, expectedBuiltinTableNames(), names)
}

// ---------------------------------------------------------------------------
// Context helper
// ---------------------------------------------------------------------------

func TestProvider_Database_WithSession_TenantScoping(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)

	base := sqle.NewBaseSession()
	identity := &auth.Identity{
		Subject:  "bob",
		TenantID: "corp",
	}
	sess := NewSession(base, identity)
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))

	db, err := p.Database(ctx, "qrdb")
	require.NoError(t, err)

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	kvTbl, ok := tbl.(*KVTable)
	require.True(t, ok)
	assert.Equal(t, tenant.ComposeNamespace("corp", "qrdb"), kvTbl.prefix)
}

// ---------------------------------------------------------------------------
// WithReadOnly / WithPrescopedKV tests
// ---------------------------------------------------------------------------

// TestProvider_WithReadOnly_StripsWriteCapability verifies that a Provider
// constructed with WithReadOnly serves tables with no write-capability
// interfaces reachable, regardless of what the underlying concrete table
// implements.
func TestProvider_WithReadOnly_StripsWriteCapability(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc, WithReadOnly())
	ctx := newTestContext()

	db, err := p.Database(ctx, "qrdb")
	require.NoError(t, err)

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	_, ok := tbl.(sqle.InsertableTable)
	assert.False(t, ok, "read-only provider must not serve an InsertableTable")
	_, ok = tbl.(sqle.DeletableTable)
	assert.False(t, ok, "read-only provider must not serve a DeletableTable")
}

// TestProvider_WithoutReadOnly_PreservesWriteCapability verifies the
// default (no WithReadOnly) behavior is unchanged: served tables keep
// their write-capability interfaces.
func TestProvider_WithoutReadOnly_PreservesWriteCapability(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	db, err := p.Database(ctx, "qrdb")
	require.NoError(t, err)

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	_, ok := tbl.(sqle.InsertableTable)
	assert.True(t, ok, "default provider must serve an InsertableTable")
}

// TestProvider_WithPrescopedKV_UsesBareKeys verifies that a Provider
// constructed with WithPrescopedKV composes no additional namespace prefix
// on top of kvSvc, even when the session carries a non-default tenant —
// the caller (e.g. the ad-hoc SQL query service backed by
// service.Registry.KVService) is responsible for having already scoped
// kvSvc to the correct (tenant, database) namespace.
func TestProvider_WithPrescopedKV_UsesBareKeys(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc, WithPrescopedKV())

	base := sqle.NewBaseSession()
	sess := NewSession(base, &auth.Identity{Subject: "bob", TenantID: "corp"})
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))

	db, err := p.Database(ctx, "qrdb")
	require.NoError(t, err)

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	kvTbl, ok := tbl.(*KVTable)
	require.True(t, ok)
	assert.Equal(t, "", kvTbl.prefix, "prescoped provider must not add a namespace prefix")
}

// ---------------------------------------------------------------------------
// NewManagerProvider tests
// ---------------------------------------------------------------------------

// newTestManager creates a database.Manager with a temp directory for testing.
func newTestManager(t *testing.T, opts ...database.ManagerOption) *database.Manager {
	t.Helper()
	dir := t.TempDir()
	if len(opts) == 0 {
		// A node always hands the provider a manager with its run mode set,
		// so a statement that names no backend gets the run mode's default.
		opts = []database.ManagerOption{database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone})}
	}
	return databasetest.NewManager(nil, dir, opts...)
}

func TestNewManagerProvider(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)

	require.NotNil(t, p)
	assert.NotNil(t, p.manager)
	assert.NotNil(t, p.kvSvc)
}

func TestNewManagerProvider_NilManager(t *testing.T) {
	svc := &mockKVService{}
	p := NewManagerProvider(nil, svc)

	require.NotNil(t, p)
	assert.Nil(t, p.manager)
}

// ---------------------------------------------------------------------------
// Manager-backed Provider.Database() tests
// ---------------------------------------------------------------------------

func TestManagerProvider_Database_Found(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:    "testdb",
		Backend: database.BackendMemory,
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	db, err := p.Database(ctx, "testdb")
	require.NoError(t, err)
	require.NotNil(t, db)
	assert.Equal(t, "testdb", db.Name())
}

func TestManagerProvider_Database_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	_, err := p.Database(ctx, "nonexistent")
	assert.IsType(t, &DatabaseNotFoundError{}, err)
}

func TestManagerProvider_Database_KVTableAccess(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:    "mydb",
		Backend: database.BackendMemory,
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	sqlDB, err := p.Database(ctx, "mydb")
	require.NoError(t, err)

	tbl, found, err := sqlDB.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "kv", tbl.Name())
}

// ---------------------------------------------------------------------------
// Manager-backed Provider.HasDatabase() tests
// ---------------------------------------------------------------------------

func TestManagerProvider_HasDatabase_True(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:    "exists",
		Backend: database.BackendMemory,
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	assert.True(t, p.HasDatabase(ctx, "exists"))
}

func TestManagerProvider_HasDatabase_False(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	assert.False(t, p.HasDatabase(ctx, "nosuchdb"))
}

// ---------------------------------------------------------------------------
// Manager-backed Provider.AllDatabases() tests
// ---------------------------------------------------------------------------

func TestManagerProvider_AllDatabases_Empty(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	assert.Empty(t, dbs)
}

func TestManagerProvider_AllDatabases_Multiple(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	for _, name := range []string{"alpha", "beta", "gamma"} {
		_, err := mgr.Create(database.DatabaseConfig{
			Name:    name,
			Backend: database.BackendMemory,
		})
		require.NoError(t, err)
	}

	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	require.Len(t, dbs, 3)

	// Manager.List() returns sorted by name.
	assert.Equal(t, "alpha", dbs[0].Name())
	assert.Equal(t, "beta", dbs[1].Name())
	assert.Equal(t, "gamma", dbs[2].Name())
}

// ---------------------------------------------------------------------------
// CreateDatabase tests
// ---------------------------------------------------------------------------

func TestManagerProvider_CreateDatabase(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	err := p.CreateDatabase(ctx, "newdb")
	require.NoError(t, err)

	// Verify the database was created.
	assert.True(t, p.HasDatabase(ctx, "newdb"))

	db, err := p.Database(ctx, "newdb")
	require.NoError(t, err)
	assert.Equal(t, "newdb", db.Name())

	_, ok := db.(*Database)
	require.True(t, ok)
}

func TestManagerProvider_CreateDatabase_Duplicate(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	err := p.CreateDatabase(ctx, "dupdb")
	require.NoError(t, err)

	err = p.CreateDatabase(ctx, "dupdb")
	assert.IsType(t, &CreateDatabaseError{}, err)
}

func TestManagerProvider_CreateDatabase_InvalidName(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	err := p.CreateDatabase(ctx, "invalid name with spaces")
	assert.IsType(t, &CreateDatabaseError{}, err)
}

func TestLegacyProvider_CreateDatabase_NotSupported(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	err := p.CreateDatabase(ctx, "newdb")
	assert.IsType(t, &MutableOperationNotSupportedError{}, err)
}

// ---------------------------------------------------------------------------
// DropDatabase tests
// ---------------------------------------------------------------------------

func TestManagerProvider_DropDatabase(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	err := p.CreateDatabase(ctx, "dropme")
	require.NoError(t, err)
	assert.True(t, p.HasDatabase(ctx, "dropme"))

	err = p.DropDatabase(ctx, "dropme")
	require.NoError(t, err)
	assert.False(t, p.HasDatabase(ctx, "dropme"))
}

func TestManagerProvider_DropDatabase_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	err := p.DropDatabase(ctx, "nonexistent")
	assert.IsType(t, &DropDatabaseError{}, err)
}

func TestLegacyProvider_DropDatabase_NotSupported(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	err := p.DropDatabase(ctx, "qrdb")
	assert.IsType(t, &MutableOperationNotSupportedError{}, err)
}

// ---------------------------------------------------------------------------
// Database.Engine() tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Legacy backward compatibility tests
// ---------------------------------------------------------------------------

func TestLegacyProvider_ManagerIsNil(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)

	assert.Nil(t, p.manager)
	assert.Equal(t, "qrdb", p.dbName)
}

func TestLegacyProvider_StillWorksSameAsBefore(t *testing.T) {
	svc := &mockKVService{}
	p := NewProvider("qrdb", svc)
	ctx := newTestContext()

	// Database lookup works.
	db, err := p.Database(ctx, "qrdb")
	require.NoError(t, err)
	assert.Equal(t, "qrdb", db.Name())

	// HasDatabase works.
	assert.True(t, p.HasDatabase(ctx, "qrdb"))
	assert.False(t, p.HasDatabase(ctx, "other"))

	// AllDatabases works.
	dbs := p.AllDatabases(ctx)
	require.Len(t, dbs, 1)
	assert.Equal(t, "qrdb", dbs[0].Name())

	// Table access works.
	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "kv", tbl.Name())

	// Table names works.
	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Contains(t, names, "kv")
}

// ---------------------------------------------------------------------------
// Manager-backed Provider with session tests
// ---------------------------------------------------------------------------

func TestManagerProvider_Database_WithSession_TenantScoping(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme",
		Name:     "tenantdb",
		Backend:  database.BackendMemory,
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc)

	base := sqle.NewBaseSession()
	identity := &auth.Identity{
		Subject:  "alice",
		TenantID: "acme",
	}
	sess := NewSession(base, identity)
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))

	db, err := p.Database(ctx, "tenantdb")
	require.NoError(t, err)

	tbl, found, err := db.GetTableInsensitive(ctx, "kv")
	require.NoError(t, err)
	assert.True(t, found)

	kvTbl, ok := tbl.(*KVTable)
	require.True(t, ok)
	assert.Equal(t, tenant.ComposeNamespace("acme", "tenantdb"), kvTbl.prefix)
}

// ---------------------------------------------------------------------------
// CreateDatabase + AllDatabases round-trip test
// ---------------------------------------------------------------------------

func TestManagerProvider_CreateDatabase_ShowsInAllDatabases(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)
	ctx := newTestContext()

	// Start empty.
	assert.Empty(t, p.AllDatabases(ctx))

	// Create two databases.
	require.NoError(t, p.CreateDatabase(ctx, "db1"))
	require.NoError(t, p.CreateDatabase(ctx, "db2"))

	dbs := p.AllDatabases(ctx)
	require.Len(t, dbs, 2)
	assert.Equal(t, "db1", dbs[0].Name())
	assert.Equal(t, "db2", dbs[1].Name())

	// Drop one.
	require.NoError(t, p.DropDatabase(ctx, "db1"))

	dbs = p.AllDatabases(ctx)
	require.Len(t, dbs, 1)
	assert.Equal(t, "db2", dbs[0].Name())
}

// ---------------------------------------------------------------------------
// ProtocolType constants tests
// ---------------------------------------------------------------------------

func TestProtocolType_Constants(t *testing.T) {
	assert.Equal(t, ProtocolType(""), ProtocolAny)
	assert.Equal(t, ProtocolType("mysql"), ProtocolMySQL)
	assert.Equal(t, ProtocolType("postgresql"), ProtocolPostgreSQL)
}

// ---------------------------------------------------------------------------
// Engine-to-tables map tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// WithProtocol option tests
// ---------------------------------------------------------------------------

func TestWithProtocol_MySQL(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))

	assert.Equal(t, ProtocolMySQL, p.protocol)
}

func TestWithProtocol_PostgreSQL(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolPostgreSQL))

	assert.Equal(t, ProtocolPostgreSQL, p.protocol)
}

func TestWithProtocol_Any(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolAny))

	assert.Equal(t, ProtocolAny, p.protocol)
}

// TestWithCollectionService_DatabaseResolvesCollections pins that the
// servicer given to WithCollectionService reaches the databases the provider
// hands out: with no relational registry, their table names list its
// collections and a collection name resolves to a CollectionTable.
func TestWithCollectionService_DatabaseResolvesCollections(t *testing.T) {
	mgr := newTestManager(t)
	_, err := mgr.Create(database.DatabaseConfig{Name: "appdb", Backend: database.BackendMemory})
	require.NoError(t, err)

	colSvc := &mockCollectionService{
		listColFn: func(context.Context, *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
			return &service.ListCollectionsResponse{
				Collections: []service.CollectionInfo{{Name: "orders"}, {Name: "products"}},
			}, nil
		},
		getInfoFn: func(_ context.Context, _, name string) (*service.CollectionInfo, error) {
			return &service.CollectionInfo{Name: name, Schema: map[string]string{"field1": "VARCHAR"}}, nil
		},
	}
	p := NewManagerProvider(mgr, &mockKVService{}, WithCollectionService(colSvc))
	ctx := newTestContext()

	db, err := p.Database(ctx, "appdb")
	require.NoError(t, err)
	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Contains(t, names, "orders")
	assert.Contains(t, names, "products")

	tbl, found, err := db.GetTableInsensitive(ctx, "mycollection")
	require.NoError(t, err)
	require.True(t, found)
	_, isCollection := tbl.(*CollectionTable)
	assert.True(t, isCollection, "a collection name must resolve to a CollectionTable")
	assert.Equal(t, "mycollection", tbl.Name())
}

// collectionsNamed is a collection service holding one collection per name,
// listed in the given order. listed counts the listings it served.
func collectionsNamed(listed *int, names ...string) *mockCollectionService {
	return &mockCollectionService{
		listColFn: func(context.Context, *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
			*listed++
			resp := &service.ListCollectionsResponse{}
			for _, name := range names {
				resp.Collections = append(resp.Collections, service.CollectionInfo{Name: name, Database: "shop"})
			}
			return resp, nil
		},
		getInfoFn: func(_ context.Context, db, name string) (*service.CollectionInfo, error) {
			for _, held := range names {
				if held == name {
					return &service.CollectionInfo{Name: name, Database: db}, nil
				}
			}
			return nil, &service.CollectionNotFoundError{Database: db, Collection: name}
		},
	}
}

// TestDatabase_GetTableInsensitive_CollectionNameCase pins the rule for a
// collection name: the exact spelling, then the all-lower-case one, then the
// first in byte order of those that differ only in case, whatever order the
// collections are listed in. Only the last step costs a listing.
func TestDatabase_GetTableInsensitive_CollectionNameCase(t *testing.T) {
	cases := []struct {
		title    string
		held     []string
		name     string
		want     string // empty: not found
		listings int
	}{
		{"exact", []string{"Orders"}, "Orders", "Orders", 0},
		{"lower-case spelling of a capital", []string{"Orders"}, "orders", "Orders", 1},
		{"upper-case spelling of a capital", []string{"Orders"}, "ORDERS", "Orders", 1},
		{"capital spelling of a lower-case name", []string{"orders"}, "Orders", "orders", 0},
		{"exact wins over lower case", []string{"orders", "Orders"}, "Orders", "Orders", 0},
		{"exact wins over a capital", []string{"Orders", "orders"}, "orders", "orders", 0},
		{"lower case wins without an exact match", []string{"ORDERS", "orders"}, "Orders", "orders", 0},
		{"byte order decides the rest", []string{"Orders", "ORDERS", "oRDERS"}, "orders", "ORDERS", 1},
		{"byte order decides the rest, listed otherwise", []string{"ORDERS", "oRDERS", "Orders"}, "orders", "ORDERS", 1},
		{"another name", []string{"Orders"}, "order", "", 1},
	}
	for _, tc := range cases {
		t.Run(tc.title, func(t *testing.T) {
			listed := 0
			db := &Database{name: "shop", kvSvc: &mockKVService{}, collectionSvc: collectionsNamed(&listed, tc.held...)}

			tbl, found, err := db.GetTableInsensitive(newTestContext(), tc.name)
			require.NoError(t, err)
			assert.Equal(t, tc.listings, listed, "listings")
			require.Equal(t, tc.want != "", found)
			if found {
				assert.Equal(t, tc.want, tbl.Name())
			}
		})
	}
}

// TestDatabase_EveryListedCollectionOpens pins that a name GetTableNames
// returns opens the collection of exactly that name.
func TestDatabase_EveryListedCollectionOpens(t *testing.T) {
	held := []string{"Orders", "orders", "ORDERS", "Invoices", "événements", "Événements"}
	listed := 0
	db := &Database{name: "shop", kvSvc: &mockKVService{}, collectionSvc: collectionsNamed(&listed, held...)}
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Subset(t, names, held)
	for _, name := range held {
		tbl, found, err := db.GetTableInsensitive(ctx, name)
		require.NoError(t, err, name)
		require.True(t, found, name)
		assert.Equal(t, name, tbl.Name())
	}
}

// TestDatabase_GetTableInsensitive_CollectionLookupFailure pins that a read
// which fails is reported: it opens no other table, and it is not answered as
// a name that does not exist.
func TestDatabase_GetTableInsensitive_CollectionLookupFailure(t *testing.T) {
	refused := &service.CollectionMetadataError{Op: "load-metadata", Err: assert.AnError}

	t.Run("the exact name cannot be read", func(t *testing.T) {
		listed := 0
		svc := collectionsNamed(&listed, "orders")
		held := svc.getInfoFn
		svc.getInfoFn = func(ctx context.Context, db, name string) (*service.CollectionInfo, error) {
			if name == "Orders" {
				return nil, refused
			}
			return held(ctx, db, name)
		}
		db := &Database{name: "shop", kvSvc: &mockKVService{}, collectionSvc: svc}

		tbl, found, err := db.GetTableInsensitive(newTestContext(), "Orders")
		require.ErrorIs(t, err, error(refused))
		assert.False(t, found)
		assert.Nil(t, tbl)
		assert.Zero(t, listed)
	})

	t.Run("the listing fails", func(t *testing.T) {
		svc := &mockCollectionService{
			listColFn: func(context.Context, *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
				return nil, refused
			},
		}
		db := &Database{name: "shop", kvSvc: &mockKVService{}, collectionSvc: svc}

		tbl, found, err := db.GetTableInsensitive(newTestContext(), "orders")
		require.ErrorIs(t, err, error(refused))
		assert.False(t, found)
		assert.Nil(t, tbl)
	})
}

// TestDatabase_GetTableInsensitive_CollectionNameCaseStaysInTheTenant pins
// that the search by case reads the session tenant's own collections and
// never the process-wide ones.
func TestDatabase_GetTableInsensitive_CollectionNameCaseStaysInTheTenant(t *testing.T) {
	listed, processWide := 0, 0
	reg := &fakeRelationalRegistry{
		collectionSvc: collectionsNamed(&listed, "Invoices"),
		tableSvcFn:    func(string, string) (service.TableServicer, error) { return &fakeTableService{}, nil },
		kvSvc:         &mockKVService{},
	}
	db := &Database{
		name: "shop", kvSvc: &mockKVService{}, registry: reg,
		collectionSvc: collectionsNamed(&processWide, "Orders"),
	}

	_, found, err := db.GetTableInsensitive(sessionContext("acme"), "orders")
	require.NoError(t, err)
	assert.False(t, found, "another scope's collection was opened")

	tbl, found, err := db.GetTableInsensitive(sessionContext("acme"), "invoices")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "Invoices", tbl.Name())
	assert.Equal(t, 2, listed)
	assert.Zero(t, processWide)
	for _, call := range reg.calls {
		assert.Equal(t, "acme", call.tenant)
		assert.Equal(t, "shop", call.db)
	}
}

func TestNewManagerProvider_NoOptions(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}
	p := NewManagerProvider(mgr, svc)

	assert.Equal(t, ProtocolAny, p.protocol)
}

// ---------------------------------------------------------------------------
// NewProviderWithEngine tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Engine-scoped GetTableNames tests
// ---------------------------------------------------------------------------

func TestDatabase_GetTableNames_LegacyAllTables(t *testing.T) {
	db := &Database{name: "legacy", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, expectedBuiltinTableNames(), names)
}

func TestDatabase_GetTableInsensitive_Legacy_AllTablesAccessible(t *testing.T) {
	db := &Database{name: "legacy", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	for _, name := range expectedBuiltinTableNames() {
		tbl, found, err := db.GetTableInsensitive(ctx, name)
		require.NoError(t, err, "table: %s", name)
		assert.True(t, found, "table: %s", name)
		assert.NotNil(t, tbl, "table: %s", name)
	}
}

// ---------------------------------------------------------------------------
// Protocol filtering tests
// ---------------------------------------------------------------------------

func TestManagerProvider_ProtocolMySQL_AllowsMySQLDatabase(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "mysqldb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: false},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))
	ctx := newTestContext()

	db, err := p.Database(ctx, "mysqldb")
	require.NoError(t, err)
	assert.Equal(t, "mysqldb", db.Name())
}

func TestManagerProvider_ProtocolMySQL_RejectsPostgreSQLOnly(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "pgdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: false, PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))
	ctx := newTestContext()

	_, err = p.Database(ctx, "pgdb")
	assert.IsType(t, &DatabaseNotFoundError{}, err)
}

func TestManagerProvider_ProtocolPostgreSQL_AllowsPostgreSQLDatabase(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "pgdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: false, PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolPostgreSQL))
	ctx := newTestContext()

	db, err := p.Database(ctx, "pgdb")
	require.NoError(t, err)
	assert.Equal(t, "pgdb", db.Name())
}

func TestManagerProvider_ProtocolPostgreSQL_RejectsMySQLOnly(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "mysqldb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: false},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolPostgreSQL))
	ctx := newTestContext()

	_, err = p.Database(ctx, "mysqldb")
	assert.IsType(t, &DatabaseNotFoundError{}, err)
}

func TestManagerProvider_ProtocolAny_AllowsAllDatabases(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "nodb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: false, PostgreSQL: false},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolAny))
	ctx := newTestContext()

	db, err := p.Database(ctx, "nodb")
	require.NoError(t, err)
	assert.Equal(t, "nodb", db.Name())
}

func TestManagerProvider_ProtocolMySQL_RejectsNoProtocolConfig(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:    "nodb",
		Backend: database.BackendMemory,
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))
	ctx := newTestContext()

	_, err = p.Database(ctx, "nodb")
	assert.IsType(t, &DatabaseNotFoundError{}, err)
}

// ---------------------------------------------------------------------------
// Protocol filtering - AllDatabases tests
// ---------------------------------------------------------------------------

func TestManagerProvider_AllDatabases_ProtocolMySQL_FiltersCorrectly(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "mysqldb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: false},
	})
	require.NoError(t, err)

	_, err = mgr.Create(database.DatabaseConfig{
		Name:     "pgdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: false, PostgreSQL: true},
	})
	require.NoError(t, err)

	_, err = mgr.Create(database.DatabaseConfig{
		Name:     "bothdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	require.Len(t, dbs, 2)

	names := make([]string, len(dbs))
	for i, db := range dbs {
		names[i] = db.Name()
	}
	assert.Contains(t, names, "mysqldb")
	assert.Contains(t, names, "bothdb")
	assert.NotContains(t, names, "pgdb")
}

func TestManagerProvider_AllDatabases_ProtocolPostgreSQL_FiltersCorrectly(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "mysqldb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: false},
	})
	require.NoError(t, err)

	_, err = mgr.Create(database.DatabaseConfig{
		Name:     "pgdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: false, PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolPostgreSQL))
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	require.Len(t, dbs, 1)
	assert.Equal(t, "pgdb", dbs[0].Name())
}

func TestManagerProvider_AllDatabases_ProtocolAny_ReturnsAll(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "db1",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true},
	})
	require.NoError(t, err)

	_, err = mgr.Create(database.DatabaseConfig{
		Name:    "db2",
		Backend: database.BackendMemory,
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc) // default: ProtocolAny
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	assert.Len(t, dbs, 2)
}

func TestManagerProvider_AllDatabases_ProtocolMySQL_EmptyWhenNoneMatch(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "pgonly",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))
	ctx := newTestContext()

	dbs := p.AllDatabases(ctx)
	assert.Empty(t, dbs)
}

// ---------------------------------------------------------------------------
// Database.hasTable tests
// ---------------------------------------------------------------------------

func TestDatabase_hasTable_Legacy_AllAllowed(t *testing.T) {
	db := &Database{name: "legacy", kvSvc: &mockKVService{}}
	for _, name := range expectedBuiltinTableNames() {
		assert.True(t, db.hasTable(name), "table: %s", name)
	}
}

// ---------------------------------------------------------------------------
// Protocol filtering with both enabled
// ---------------------------------------------------------------------------

func TestManagerProvider_ProtocolMySQL_BothEnabled_Allowed(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "bothdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolMySQL))
	ctx := newTestContext()

	db, err := p.Database(ctx, "bothdb")
	require.NoError(t, err)
	assert.Equal(t, "bothdb", db.Name())
}

func TestManagerProvider_ProtocolPostgreSQL_BothEnabled_Allowed(t *testing.T) {
	mgr := newTestManager(t)
	svc := &mockKVService{}

	_, err := mgr.Create(database.DatabaseConfig{
		Name:     "bothdb",
		Backend:  database.BackendMemory,
		Protocol: database.ProtocolConfig{MySQL: true, PostgreSQL: true},
	})
	require.NoError(t, err)

	p := NewManagerProvider(mgr, svc, WithProtocol(ProtocolPostgreSQL))
	ctx := newTestContext()

	db, err := p.Database(ctx, "bothdb")
	require.NoError(t, err)
	assert.Equal(t, "bothdb", db.Name())
}
