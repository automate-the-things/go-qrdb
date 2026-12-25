//go:build qrdb_sql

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

// TestDatabase_EngineTables_CollectionUnderReservedName proves a collection
// that holds a reserved name neither answers for the withdrawn table nor is
// listed: a listed name whose lookup is refused would fail every
// information_schema view of the database.
func TestDatabase_EngineTables_CollectionUnderReservedName(t *testing.T) {
	db := &Database{name: "qrdb", kvSvc: &mockKVService{}, collectionSvc: &mockCollectionService{
		listColFn: func(context.Context, *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
			return &service.ListCollectionsResponse{Collections: []service.CollectionInfo{
				{Name: "QRDB_ts_metrics"}, {Name: "orders"},
			}}, nil
		},
		getInfoFn: func(_ context.Context, _, name string) (*service.CollectionInfo, error) {
			return &service.CollectionInfo{Name: name}, nil
		},
	}}
	ctx := newTestContext()

	names, err := db.GetTableNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"kv", "orders"}, names)

	_, found, err := db.GetTableInsensitive(ctx, "qrdb_ts_metrics")
	assertWithdrawnTableError(t, err, "qrdb_ts_metrics", "time-series")
	assert.False(t, found)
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
