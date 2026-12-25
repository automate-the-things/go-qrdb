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
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// singleNameIndex is an index service that holds one index and refuses every
// other name, as the real service does.
func singleNameIndex(name string, keys ...string) *entityMockIndexServicer {
	return &entityMockIndexServicer{
		listFn: func(context.Context) ([]string, error) { return []string{name}, nil },
		queryFn: func(_ context.Context, indexName string, _ []byte) ([][]byte, error) {
			if indexName != name {
				return nil, &service.IndexNotFoundError{Name: indexName}
			}
			out := make([][]byte, 0, len(keys))
			for _, k := range keys {
				out = append(out, []byte(k))
			}
			return out, nil
		},
	}
}

// lookupRows resolves rng on the table's index of column and reads the rows.
func lookupRows(t *testing.T, tbl *EntityTable, column string, rng sqle.MySQLRangeColumnExpr) ([]sqle.Row, error) {
	t.Helper()
	ctx := newTestContext()
	indexes, err := tbl.GetIndexes(ctx)
	require.NoError(t, err)
	var idx sqle.Index
	for _, i := range indexes {
		if i.(*qrdbIndex).firstColumn() == column {
			idx = i
		}
	}
	require.NotNil(t, idx, "no index is offered on %s", column)

	iter, err := tbl.LookupPartitions(ctx, sqle.IndexLookup{
		Index:  idx,
		Ranges: sqle.MySQLRangeCollection{sqle.MySQLRange{rng}},
	})
	if err != nil {
		return nil, err
	}
	part, err := iter.Next(ctx)
	require.NoError(t, err)
	rows, err := tbl.PartitionRows(ctx, part)
	if err != nil {
		return nil, err
	}
	return sqle.RowIterToRows(ctx, rows)
}

func TestEntityTable_LookupUsesDAOIndexName(t *testing.T) {
	for _, tc := range []struct {
		name, database, prefix, index string
	}{
		{"no database", "", "", "users.Email"},
		{"with database", "shop", "", "shop.users.Email"},
		{"no database in a namespace", "", "acme/shop/", "acme/shop/users.Email"},
		{"with database in a namespace", "shop", "acme/shop/", "acme/shop/shop.users.Email"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := testRegistration()
			reg.Database = tc.database
			reg.CodecType = "json"
			key := tc.prefix + "users/1"
			kv := &mockKVService{getFn: func(_ context.Context, k string) ([]byte, error) {
				if k != key {
					return nil, &service.KeyNotFoundError{Key: k}
				}
				return json.Marshal(&testEntity{ID: 1, Email: "a@b"})
			}}
			tbl := NewEntityTable(kv, tc.prefix, reg, singleNameIndex(tc.index, key))

			rows, err := lookupRows(t, tbl, "email", sqle.ClosedRangeColumnExpr("a@b", "a@b", types.LongText))
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, uint64(1), rows[0][0])
		})
	}
}

// A range that includes NULL has rows the index holds no entry for, so it is
// answered by the full scan.
func TestEntityTable_NullLookupScansTheTable(t *testing.T) {
	reg := testRegistration()
	kv := &mockKVService{scanFn: func(context.Context, string) (map[string][]byte, error) {
		return map[string][]byte{"users/1": marshalTestEntity(&testEntity{ID: 1})}, nil
	}}
	tbl := NewEntityTable(kv, "", reg, singleNameIndex("testdb.users.Email"))

	rows, err := lookupRows(t, tbl, "email", sqle.NullRangeColumnExpr(types.LongText))
	require.NoError(t, err)
	require.Len(t, rows, 1)
}

func TestEntityTable_IndexedReadErrorIsReturned(t *testing.T) {
	kv := &mockKVService{getFn: func(_ context.Context, key string) ([]byte, error) {
		if key == "users/2" {
			return nil, context.Canceled
		}
		return marshalTestEntity(&testEntity{ID: 1}), nil
	}}
	tbl := NewEntityTable(kv, "", testRegistration(), singleNameIndex("testdb.users.Email", "users/1", "users/2"))

	_, err := lookupRows(t, tbl, "email", sqle.ClosedRangeColumnExpr("a@b", "a@b", types.LongText))
	require.ErrorIs(t, err, context.Canceled)
}

func TestEntityTable_GetIndexesWithoutSubsystem(t *testing.T) {
	failure := errors.New("shard unavailable")
	for _, tc := range []struct {
		name    string
		listErr error
		want    error
	}{
		{"not configured", &service.SubsystemNotConfiguredError{Subsystem: "index"}, nil},
		{"other failure", failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &entityMockIndexServicer{listFn: func(context.Context) ([]string, error) { return nil, tc.listErr }}
			indexes, err := NewEntityTable(&mockKVService{}, "", testRegistration(), svc).GetIndexes(newTestContext())
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, indexes)
		})
	}
}

func TestEntityTable_SQLIndexType(t *testing.T) {
	for _, tc := range []struct {
		value any
		codec string
		want  string
	}{
		{"", "json", "string"},
		{new(string), "json", "string"},
		{int32(0), "json", "int64"},
		{uint8(0), "json", "uint64"},
		{float64(0), "json", "float64"},
		{float32(0), "json", ""},
		{false, "json", ""},
		{new(int64), "json", ""},
		{time.Time{}, "json", ""},
		{"", "msgpack", ""},
	} {
		reg := testRegistration()
		reg.CodecType = tc.codec
		goType := reflect.TypeOf(tc.value)
		got, ok := NewEntityTable(&mockKVService{}, "", reg, nil).sqlIndexType(entity.FieldMeta{Indexed: true, GoType: goType})
		require.Equal(t, tc.want, got, "%s as %s", goType, tc.codec)
		require.Equal(t, tc.want != "", ok, "%s as %s", goType, tc.codec)
	}
}

func TestIndexAnswersRange(t *testing.T) {
	text, number := types.LongText, types.Int64
	for _, tc := range []struct {
		name                   string
		rng                    sqle.MySQLRangeColumnExpr
		numeric, caseSensitive bool
		want                   bool
	}{
		{"value", sqle.ClosedRangeColumnExpr("a", "a", text), false, true, true},
		{"empty string", sqle.ClosedRangeColumnExpr("", "", text), false, true, false},
		{"text range", sqle.ClosedRangeColumnExpr("a", "c", text), false, true, true},
		{"folded value", sqle.ClosedRangeColumnExpr("a", "a", text), false, false, true},
		{"folded range", sqle.ClosedRangeColumnExpr("a", "c", text), false, false, false},
		{"zero", sqle.ClosedRangeColumnExpr(int64(0), int64(0), number), true, false, false},
		{"positive range", sqle.ClosedRangeColumnExpr(int64(5), int64(30), number), true, false, true},
		{"negative range", sqle.ClosedRangeColumnExpr(int64(-9), int64(-1), number), true, false, true},
		{"range over zero", sqle.ClosedRangeColumnExpr(int64(-1), int64(1), number), true, false, false},
		{"above zero", sqle.GreaterThanRangeColumnExpr(int64(0), number), true, false, true},
		{"zero and above", sqle.GreaterOrEqualRangeColumnExpr(int64(0), number), true, false, false},
		{"not a number", sqle.ClosedRangeColumnExpr("x", "y", text), true, false, false},
		{"null", sqle.NullRangeColumnExpr(text), false, true, false},
		{"not null", sqle.NotNullRangeColumnExpr(text), false, true, false},
		{"all", sqle.AllRangeColumnExpr(text), false, true, false},
		{"empty", sqle.EmptyRangeColumnExpr(text), false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, indexAnswersRange(sqle.MySQLRange{tc.rng}, tc.numeric, tc.caseSensitive))
		})
	}
	require.False(t, indexAnswersRange(sqle.MySQLRange{}, false, true))
}

// The entity table's index servicer covers the session's scope, as its KV
// servicer does.
func TestDatabase_EntityIndexService(t *testing.T) {
	provided, scoped := singleNameIndex("provided"), singleNameIndex("scoped")
	refusal := &service.BarrierSealedError{Database: "shop"}

	db := &Database{name: "shop"}
	got, err := db.entityIndexService(tenantContext("acme"))
	require.NoError(t, err)
	require.Nil(t, got)

	db = &Database{name: "shop", indexSvc: provided}
	got, err = db.entityIndexService(tenantContext("acme"))
	require.NoError(t, err)
	require.Same(t, provided, got)

	db.prescopedKV = true
	got, err = db.entityIndexService(tenantContext("acme"))
	require.NoError(t, err)
	require.Nil(t, got)

	reg := &fakeRelationalRegistry{indexSvc: scoped}
	db = &Database{name: "shop", indexSvc: provided, registry: reg}
	got, err = db.entityIndexService(tenantContext("acme"))
	require.NoError(t, err)
	require.Same(t, scoped, got)
	require.Contains(t, reg.calls, relationalScopeCall{service: "index", tenant: "acme", db: "shop"})

	for _, missing := range []error{
		&service.CapabilityUnsupportedError{Message: "index"},
		&service.SubsystemNotConfiguredError{Subsystem: "index"},
	} {
		reg.indexErr = missing
		got, err = db.entityIndexService(tenantContext("acme"))
		require.NoError(t, err)
		require.Nil(t, got)
	}

	reg.indexErr = refusal
	_, err = db.entityIndexService(tenantContext("acme"))
	require.ErrorIs(t, err, refusal)
}
