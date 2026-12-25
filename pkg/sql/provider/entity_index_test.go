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
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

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
