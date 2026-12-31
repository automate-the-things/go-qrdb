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
	"strings"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// engineTableCases lists every withdrawn engine table under its reserved name
// (OD-12), with the engine its refusal names.
var engineTableCases = []struct {
	name   string
	engine string
}{
	{"qrdb_ts_datapoints", "time-series"},
	{"qrdb_ts_metrics", "time-series"},
	{"qrdb_vector_namespaces", "vector"},
	{"qrdb_vector_vectors", "vector"},
}

// assertWithdrawnTableError asserts err is the refusal a read of a withdrawn
// engine table reaches clients as: MySQL 1235, SQLSTATE 42000, and a message
// naming the table and its engine.
func assertWithdrawnTableError(t *testing.T, err error, name, engine string) {
	t.Helper()
	assertReservedNameSQLError(t, err, mysql.ERNotSupportedYet,
		"provider: table "+strings.ToLower(name)+" is not served: the "+engine+" engine is not readable over SQL")
}

// assertEngineTableWithdrawn checks that a lookup of name, in any letter
// case, is refused and never answers a table or a plain not-found.
func assertEngineTableWithdrawn(t *testing.T, name, engine string) {
	t.Helper()
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	tbl, found, err := db.GetTableInsensitive(newTestContext(), name)
	assertWithdrawnTableError(t, err, name, engine)
	assert.False(t, found)
	assert.Nil(t, tbl)
}

func TestDatabase_EngineTables_OldNamesAreNotEngineTables(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()
	for _, name := range []string{"metrics", "vectors", "datapoints", "namespaces"} {
		t.Run(name, func(t *testing.T) {
			assert.False(t, db.hasTable(name))
			_, found, err := db.GetTableInsensitive(ctx, name)
			require.NoError(t, err)
			assert.False(t, found, "%s is no longer an engine table", name)
		})
	}
}

func TestDatabase_EngineTables_WithdrawnWhetherOrNotCompiledIn(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}}
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"kv"}, names)

	for _, tc := range engineTableCases {
		for _, spelling := range []string{tc.name, mixedCase(tc.name)} {
			t.Run(spelling, func(t *testing.T) {
				assert.False(t, db.hasTable(spelling))
				assertEngineTableWithdrawn(t, spelling, tc.engine)
			})
		}
	}
}

// reservedCollections serves the given collections, each with one document.
func reservedCollections(names ...string) *mockCollectionService {
	infos := make([]service.CollectionInfo, len(names))
	for i, name := range names {
		infos[i] = service.CollectionInfo{Name: name, Schema: map[string]string{"note": "VARCHAR"}}
	}
	return &mockCollectionService{
		listColFn: func(context.Context, *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
			return &service.ListCollectionsResponse{Collections: infos}, nil
		},
		getInfoFn: func(_ context.Context, db, name string) (*service.CollectionInfo, error) {
			for i := range infos {
				if infos[i].Name == name {
					return &infos[i], nil
				}
			}
			return nil, &service.CollectionNotFoundError{Database: db, Collection: name}
		},
		listDocsFn: func(_ context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
			return &service.ListDocumentsResponse{Documents: []service.GetDocumentResponse{
				{ID: 7, Document: map[string]interface{}{"note": "kept in " + req.Collection}},
			}}, nil
		},
	}
}

// assertOtherEngineTablesWithdrawn asserts every reserved name but held is
// refused by db.
func assertOtherEngineTablesWithdrawn(t *testing.T, db *Database, held string) {
	t.Helper()
	for _, tc := range engineTableCases {
		if tc.name == held {
			continue
		}
		tbl, found, err := db.GetTableInsensitive(newTestContext(), tc.name)
		assertWithdrawnTableError(t, err, tc.name, tc.engine)
		assert.False(t, found)
		assert.Nil(t, tbl)
	}
}

// TestDatabase_EngineTables_CollectionUnderReservedName proves a collection
// that holds a reserved name stays listed and readable, whether or not the
// engine is compiled in, and that the names it does not hold stay refused.
func TestDatabase_EngineTables_CollectionUnderReservedName(t *testing.T) {
	for _, tc := range engineTableCases {
		t.Run(tc.name, func(t *testing.T) {
			db := &Database{name: "qrdb", kvSvc: &mockKVService{}, collectionSvc: reservedCollections(tc.name, "orders")}
			ctx := newTestContext()

			names, err := db.GetTableNames(ctx)
			require.NoError(t, err)
			assert.Equal(t, []string{"kv", tc.name, "orders"}, names)

			for _, spelling := range []string{tc.name, mixedCase(tc.name)} {
				tbl, found, err := db.GetTableInsensitive(ctx, spelling)
				require.NoError(t, err, spelling)
				require.True(t, found, spelling)
				require.IsType(t, &CollectionTable{}, tbl)

				iter, err := tbl.PartitionRows(ctx, &collectionPartition{})
				require.NoError(t, err)
				row, err := iter.Next(ctx)
				require.NoError(t, err)
				assert.Equal(t, sqle.Row{uint64(7), "kept in " + tc.name}, row)
			}
			assertOtherEngineTablesWithdrawn(t, db, tc.name)
		})
	}
}

// TestDatabase_EngineTables_ListedNameIsReadable proves a reserved name is
// listed only when its lookup finds the holder. A collection lookup folds the
// name to lower case, so a collection stored under another spelling is not
// found; information_schema would fail as a whole on such a listed name.
func TestDatabase_EngineTables_ListedNameIsReadable(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}, collectionSvc: reservedCollections("QRDB_ts_metrics", "orders")}
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"kv", "orders"}, names)
	assertOtherEngineTablesWithdrawn(t, db, "")
}

// TestDatabase_EngineTables_RelationalTableUnderReservedName proves a
// relational table stored under a reserved name stays listed and readable.
func TestDatabase_EngineTables_RelationalTableUnderReservedName(t *testing.T) {
	h := newDDLHarness()
	req := autoIncCreateRequest()
	req.Name = "qrdb_vector_vectors"
	_, err := h.tableSvc.CreateTable(context.Background(), req)
	require.NoError(t, err)
	db := h.newDDLDatabase("shop")
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Contains(t, names, "qrdb_vector_vectors")

	tbl, found, err := db.GetTableInsensitive(ctx, "QRDB_vector_vectors")
	require.NoError(t, err)
	require.True(t, found)
	require.IsType(t, &RelationalTable{}, tbl)
	assertOtherEngineTablesWithdrawn(t, db, "qrdb_vector_vectors")
}

// TestDatabase_EngineTables_EntityUnderReservedName proves an entity type
// registered under a reserved name is served in its own database, and that the
// name stays refused in a database that does not hold it.
func TestDatabase_EngineTables_EntityUnderReservedName(t *testing.T) {
	registerScopedEntity(t, "qrdb_ts_metrics", "a")
	db, other := scopeTestDatabase(t, "a"), scopeTestDatabase(t, "b")

	names, err := db.GetTableNames(sessionContext("acme"))
	require.NoError(t, err)
	assert.Contains(t, names, "qrdb_ts_metrics")
	assert.Equal(t, "qrdb_ts_metrics", openEntity(t, db, "qrdb_ts_metrics"))

	names, err = other.GetTableNames(sessionContext("acme"))
	require.NoError(t, err)
	assert.NotContains(t, names, "qrdb_ts_metrics")
	_, found, err := other.GetTableInsensitive(sessionContext("acme"), "qrdb_ts_metrics")
	assertWithdrawnTableError(t, err, "qrdb_ts_metrics", "time-series")
	assert.False(t, found)
}

// TestDatabase_EngineTables_HeldNameStaysReserved proves a holder does not
// free its name: CREATE TABLE and RENAME TABLE to it stay refused.
func TestDatabase_EngineTables_HeldNameStaysReserved(t *testing.T) {
	h := newDDLHarness()
	reg, ok := h.registry.(*fakeRelationalRegistry)
	require.True(t, ok)
	reg.collectionSvc = reservedCollections("qrdb_ts_metrics")
	db := h.newDDLDatabase("shop")
	ctx := newTestContext()
	require.NoError(t, db.CreateTable(ctx, "widgets", oneColumnSchema("widgets"), sqle.Collation_Default, ""))
	_, found, err := db.GetTableInsensitive(ctx, "qrdb_ts_metrics")
	require.NoError(t, err)
	require.True(t, found)

	const message = "provider: table name is reserved: qrdb_ts_metrics"
	err = db.CreateTable(ctx, "qrdb_ts_metrics", oneColumnSchema("qrdb_ts_metrics"), sqle.Collation_Default, "")
	assertReservedNameSQLError(t, err, ErrCodeReservedTableName, message)
	assertReservedNameSQLError(t, db.RenameTable(ctx, "widgets", "qrdb_ts_metrics"), ErrCodeReservedTableName, message)
}

func TestDatabase_CreateTable_ReservedEngineTableNameRefused(t *testing.T) {
	h := newDDLHarness()
	db := h.newDDLDatabase("shop")
	ctx := newTestContext()

	for _, tc := range engineTableCases {
		for _, spelling := range []string{tc.name, mixedCase(tc.name)} {
			t.Run(spelling, func(t *testing.T) {
				err := db.CreateTable(ctx, spelling, oneColumnSchema(spelling), sqle.Collation_Default, "")
				assertReservedNameSQLError(t, err, ErrCodeReservedTableName, "provider: table name is reserved: "+spelling)
			})
		}
	}

	names, err := h.tableSvc.ListTables(context.Background(), "shop")
	require.NoError(t, err)
	assert.Empty(t, names, "a refused CREATE TABLE writes nothing")
}

// assertReservedNameSQLError asserts err is the *mysql.SQLError a reserved
// name refusal reaches clients as: the code, SQLSTATE 42000 and a message
// naming the reserved name.
func assertReservedNameSQLError(t *testing.T, err error, code int, message string) {
	t.Helper()
	var sqlErr *mysql.SQLError
	require.ErrorAs(t, err, &sqlErr, "got %v", err)
	assert.Equal(t, code, sqlErr.Num)
	assert.Equal(t, "42000", sqlErr.SQLState())
	assert.Contains(t, sqlErr.Message, message)
}

func TestDatabase_RenameTable_ToReservedEngineTableNameRefused(t *testing.T) {
	h := newDDLHarness()
	db := h.newDDLDatabase("shop")
	ctx := newTestContext()
	require.NoError(t, db.CreateTable(ctx, "widgets", oneColumnSchema("widgets"), sqle.Collation_Default, ""))

	for _, tc := range engineTableCases {
		for _, spelling := range []string{tc.name, mixedCase(tc.name)} {
			t.Run(spelling, func(t *testing.T) {
				err := db.RenameTable(ctx, "widgets", spelling)
				assertReservedNameSQLError(t, err, ErrCodeReservedTableName, "provider: table name is reserved: "+spelling)
			})
		}
	}

	names, err := h.tableSvc.ListTables(context.Background(), "shop")
	require.NoError(t, err)
	assert.Equal(t, []string{"widgets"}, names, "a refused RENAME TABLE leaves the table in place")
}

func TestDatabase_CreateTable_NamedLikeOldEngineTable(t *testing.T) {
	h := newDDLHarness()
	db := h.newDDLDatabase("shop")
	ctx := newTestContext()

	for _, name := range []string{"metrics", "vectors"} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, db.CreateTable(ctx, name, oneColumnSchema(name), sqle.Collation_Default, ""))
			tbl, found, err := db.GetTableInsensitive(ctx, name)
			require.NoError(t, err)
			require.True(t, found)
			assert.Equal(t, name, tbl.Name())
			assert.NotContains(t, []string{"*provider.MetricsTable", "*provider.VectorsTable"},
				typeName(tbl), "the relational table, not an engine table")
			schema := tbl.Schema(ctx)
			require.Len(t, schema, 1)
			assert.Equal(t, "id", schema[0].Name)
		})
	}
}

// oneColumnSchema is a one-column primary-key schema for table name.
func oneColumnSchema(name string) sqle.PrimaryKeySchema {
	return sqle.NewPrimaryKeySchema(sqle.Schema{
		{Name: "id", Type: types.Int64, Nullable: false, Source: name, PrimaryKey: true},
	})
}

// mixedCase upper-cases every other letter of s.
func mixedCase(s string) string {
	b := []byte(s)
	for i := 0; i < len(b); i += 2 {
		if b[i] >= 'a' && b[i] <= 'z' {
			b[i] -= 'a' - 'A'
		}
	}
	return string(b)
}

// typeName is the dynamic type of tbl, for messages and type checks.
func typeName(tbl sqle.Table) string {
	switch tbl.(type) {
	case *MetricsTable:
		return "*provider.MetricsTable"
	case *VectorsTable:
		return "*provider.VectorsTable"
	default:
		return "other"
	}
}
