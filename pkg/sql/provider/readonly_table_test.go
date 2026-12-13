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
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestNewReadOnlyTable_Nil verifies newReadOnlyTable passes nil through
// unchanged instead of wrapping it.
func TestNewReadOnlyTable_Nil(t *testing.T) {
	assert.Nil(t, newReadOnlyTable(nil))
}

// TestNewReadOnlyTable_PreservesReadSurface verifies the wrapper still
// answers the base sql.Table surface (Name, String, Schema, Collation,
// Partitions, PartitionRows) by delegating to the wrapped table.
func TestNewReadOnlyTable_PreservesReadSurface(t *testing.T) {
	kv := &mockKVService{}
	inner := NewKVTable(kv, tenant.ComposeNamespace("system", ""), nil)

	wrapped := newReadOnlyTable(inner)
	require.NotNil(t, wrapped)

	assert.Equal(t, inner.Name(), wrapped.Name())
	assert.Equal(t, inner.String(), wrapped.String())
	assert.Equal(t, inner.Schema(newTestContext()), wrapped.Schema(newTestContext()))
	assert.Equal(t, inner.Collation(), wrapped.Collation())

	ctx := newTestContext()
	_, err := wrapped.Partitions(ctx)
	require.NoError(t, err)
}

// TestNewReadOnlyTable_StripsWriteCapability verifies that a table
// implementing every write-capability interface no longer exposes any of
// them once wrapped: a type assertion for InsertableTable, UpdatableTable,
// DeletableTable, or ReplaceableTable against the wrapped value must fail
// even though the underlying concrete *KVTable satisfies all four. This is
// the structural guarantee the ad-hoc SQL query engine's read-only mode
// relies on.
func TestNewReadOnlyTable_StripsWriteCapability(t *testing.T) {
	inner := NewKVTable(&mockKVService{}, tenant.ComposeNamespace("system", ""), nil)

	// Sanity check: the unwrapped concrete table DOES implement every
	// write-capability interface, so the assertions below are meaningful.
	var _ sqle.InsertableTable = inner
	var _ sqle.UpdatableTable = inner
	var _ sqle.DeletableTable = inner
	var _ sqle.ReplaceableTable = inner

	wrapped := newReadOnlyTable(inner)

	_, ok := wrapped.(sqle.InsertableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.InsertableTable")

	_, ok = wrapped.(sqle.UpdatableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.UpdatableTable")

	_, ok = wrapped.(sqle.DeletableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.DeletableTable")

	_, ok = wrapped.(sqle.ReplaceableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.ReplaceableTable")
}

// TestNewReadOnlyTable_StripsRelationalDDLCapability verifies the same
// structural guarantee for a *RelationalTable: AlterableTable,
// IndexAlterableTable, IndexBuildingTable, and RewritableTable must all be
// unreachable through the wrapper even though the concrete
// *RelationalTable genuinely implements every one of them.
func TestNewReadOnlyTable_StripsRelationalDDLCapability(t *testing.T) {
	def := testUsersDef()
	inner, err := NewRelationalTable(def, &mockKVService{}, nil)
	require.NoError(t, err)

	// Sanity check: the unwrapped concrete table DOES implement every DDL
	// capability interface.
	var _ sqle.AlterableTable = inner
	var _ sqle.IndexAlterableTable = inner
	var _ sqle.IndexBuildingTable = inner
	var _ sqle.RewritableTable = inner

	wrapped := newReadOnlyTable(inner)

	_, ok := wrapped.(sqle.AlterableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.AlterableTable")
	_, ok = wrapped.(sqle.IndexAlterableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.IndexAlterableTable")
	_, ok = wrapped.(sqle.IndexBuildingTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.IndexBuildingTable")
	_, ok = wrapped.(sqle.RewritableTable)
	assert.False(t, ok, "readOnlyTable must not satisfy sql.RewritableTable")
}

// TestNewReadOnlyTable_IndexedAccessIsReadOnly pins that the read-only
// wrapper reports the wrapped table's indexes (SHOW INDEX through the
// read-only REST surface lists PRIMARY) and that the indexed access it hands
// the analyzer is the wrapped table's, behind a read-only wrapper that
// satisfies none of the write or DDL interfaces.
func TestNewReadOnlyTable_IndexedAccessIsReadOnly(t *testing.T) {
	inner, err := NewRelationalTable(testUsersDef(), &mockKVService{}, nil)
	require.NoError(t, err)
	ctx := sqle.NewEmptyContext()
	want, err := inner.GetIndexes(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, want, "fixture table must have a primary key")

	wrapped := newReadOnlyTable(inner)
	ia, ok := wrapped.(sqle.IndexAddressable)
	require.True(t, ok, "readOnlyTable must list indexes for SHOW INDEX")
	got, err := ia.GetIndexes(ctx)
	require.NoError(t, err)
	require.Len(t, got, len(want))
	for i := range want {
		assert.Equal(t, want[i].ID(), got[i].ID())
	}
	assert.Equal(t, "PRIMARY", got[0].ID())
	assert.False(t, ia.PreciseMatch(), "the read-only surface always keeps the WHERE filter")
	_, ok = wrapped.(sqle.IndexedTable)
	assert.False(t, ok, "readOnlyTable itself must not satisfy sql.IndexedTable")

	// The indexed access is the wrapped table's, wrapped read-only, or for
	// a lookup the wrapped table's keys cannot answer exactly (here one
	// naming no index) a scan of the table: either serves LookupPartitions
	// and nothing that writes or alters.
	scan := ia.IndexedAccess(ctx, sqle.IndexLookup{})
	_, ok = scan.(*readOnlyScanIndexedTable)
	assert.True(t, ok, "a lookup naming no index column types is answered by a scan")
	indexed := ia.IndexedAccess(ctx, sqle.IndexLookup{Index: got[0]})
	require.NotNil(t, indexed, "an index-addressable wrapped table yields an indexed access")
	switch indexed.(type) {
	case *readOnlyIndexedTable, *readOnlyScanIndexedTable:
	default:
		t.Fatalf("the indexed access is %T, not a read-only wrapper", indexed)
	}

	for _, access := range []sqle.IndexedTable{scan, indexed} {
		assert.Equal(t, inner.Name(), access.Name())
		assert.Equal(t, inner.Schema(ctx), access.Schema(ctx))
		_, ok = access.(sqle.InsertableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.InsertableTable")
		_, ok = access.(sqle.UpdatableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.UpdatableTable")
		_, ok = access.(sqle.DeletableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.DeletableTable")
		_, ok = access.(sqle.ReplaceableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.ReplaceableTable")
		_, ok = access.(sqle.AlterableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.AlterableTable")
		_, ok = access.(sqle.IndexAlterableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.IndexAlterableTable")
		_, ok = access.(sqle.IndexBuildingTable)
		assert.False(t, ok, "indexed access must not satisfy sql.IndexBuildingTable")
		_, ok = access.(sqle.RewritableTable)
		assert.False(t, ok, "indexed access must not satisfy sql.RewritableTable")
		_, ok = access.(sqle.IndexAddressable)
		assert.False(t, ok, "indexed access must not hand out further indexed access")
	}
}

// TestReadOnlyProvider_IndexedSelectsReturnTheRightRows runs primary-key
// (equality, range, BETWEEN, miss) and secondary-index SELECTs through a
// go-mysql-server engine over the read-only provider, the path the
// read-only REST /sql/query serves. The read-only table is
// index-addressable, so the analyzer may plan an indexed access for each
// filter; every query must still return exactly the matching rows.
func TestReadOnlyProvider_IndexedSelectsReturnTheRightRows(t *testing.T) {
	h := newDDLHarness()
	rw := h.newDDLProvider("shop")
	mustExecQuery(t, rw, "shop", "CREATE TABLE orders (id INT PRIMARY KEY, owner VARCHAR(64), total INT)")
	mustExecQuery(t, rw, "shop", "CREATE INDEX idx_orders_owner ON orders (owner)")
	mustExecQuery(t, rw, "shop",
		"INSERT INTO orders (id, owner, total) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'carol', 30), (4, 'bob', 40)")

	ro := NewProvider("shop", h.kvSvc, WithRegistry(h.registry), WithReadOnly())
	ids := func(t *testing.T, query string) []int64 {
		t.Helper()
		_, rows := mustExecQuery(t, ro, "shop", query)
		got := make([]int64, 0, len(rows))
		for _, row := range rows {
			switch v := row[0].(type) {
			case int32:
				got = append(got, int64(v))
			case int64:
				got = append(got, v)
			default:
				t.Fatalf("query %q: id %v is %T", query, row[0], row[0])
			}
		}
		return got
	}

	cases := []struct {
		name  string
		query string
		want  []int64
	}{
		{"pk equality", "SELECT id FROM orders WHERE id = 2", []int64{2}},
		{"pk range", "SELECT id FROM orders WHERE id > 1 AND id < 4 ORDER BY id", []int64{2, 3}},
		{"pk between", "SELECT id FROM orders WHERE id BETWEEN 2 AND 3 ORDER BY id", []int64{2, 3}},
		{"pk miss", "SELECT id FROM orders WHERE id = 99", []int64{}},
		{"secondary index", "SELECT id FROM orders WHERE owner = 'bob' ORDER BY id", []int64{2, 4}},
		{"secondary miss", "SELECT id FROM orders WHERE owner = 'nobody'", []int64{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ids(t, tc.query))
		})
	}

	// The read-only surface still refuses writes.
	_, _, err := execQuery(ro, "shop", "INSERT INTO orders (id, owner, total) VALUES (5, 'dave', 50)")
	require.Error(t, err)
	_, _, err = execQuery(ro, "shop", "DELETE FROM orders WHERE id = 2")
	require.Error(t, err)
}

// SQL equality can span several physical keys: -0 and 0 are equal DOUBLEs
// with distinct keys. An indexed equality through the read-only surface returns the
// same rows as a full scan with the same predicate.
func TestReadOnlyProvider_IndexedEqualityMatchesTheFullScan(t *testing.T) {
	h := newDDLHarness()
	rw := h.newDDLProvider("shop")
	mustExecQuery(t, rw, "shop",
		"CREATE TABLE m (id INT PRIMARY KEY, v DOUBLE)")
	mustExecQuery(t, rw, "shop", "CREATE INDEX idx_m_v ON m (v)")
	mustExecQuery(t, rw, "shop", "INSERT INTO m (id, v) VALUES (1, -0e0), (2, 0e0), (3, 1.5)")

	ro := NewProvider("shop", h.kvSvc, WithRegistry(h.registry), WithReadOnly())
	ids := func(t *testing.T, query string) []int64 {
		t.Helper()
		_, rows := mustExecQuery(t, ro, "shop", query)
		got := make([]int64, 0, len(rows))
		for _, row := range rows {
			switch v := row[0].(type) {
			case int32:
				got = append(got, int64(v))
			case int64:
				got = append(got, v)
			default:
				t.Fatalf("query %q: id %v is %T", query, row[0], row[0])
			}
		}
		return got
	}

	for _, tc := range []struct{ indexed, scan string }{
		{"SELECT id FROM m WHERE v = 0 ORDER BY id", "SELECT id FROM m WHERE v + 0 = 0 ORDER BY id"},
		{"SELECT id FROM m WHERE v = -0e0 ORDER BY id", "SELECT id FROM m WHERE v + 0 = -0e0 ORDER BY id"},
	} {
		t.Run(tc.indexed, func(t *testing.T) {
			full := ids(t, tc.scan)
			require.Equal(t, []int64{1, 2}, full, "the full scan finds both rows of the equality class")
			assert.Equal(t, full, ids(t, tc.indexed))
		})
	}
}

// TestReadOnlyTable_EntityWithoutIndexServiceKeepsTheFilter pins the case
// that made the read-only surface keep every WHERE filter: an entity table
// built without an index service advertises its indexed fields and claims a
// precise match, yet answers a lookup on one with every partition. Behind
// the read-only wrapper the analyzer is told the match is not precise, so
// it filters the rows the fallback returns instead of trusting them.
func TestReadOnlyTable_EntityWithoutIndexServiceKeepsTheFilter(t *testing.T) {
	inner := NewEntityTable(&mockKVService{}, tenant.ComposeNamespace("tenant1", ""), testRegistration(), nil)
	ctx := newTestContext()
	advertised, err := inner.GetIndexes(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, advertised, "the entity table advertises its indexed fields")
	require.True(t, inner.PreciseMatch(), "and claims its lookups are precise")

	wrapped := newReadOnlyTable(inner).(sqle.IndexAddressable)
	assert.False(t, wrapped.PreciseMatch(), "the read-only wrapper never lets the analyzer drop the filter")

	// The lookup it would be trusted with returns the unfiltered partition.
	indexed := wrapped.IndexedAccess(ctx, sqle.IndexLookup{Index: advertised[0]})
	require.NotNil(t, indexed)
	iter, err := indexed.LookupPartitions(ctx, sqle.IndexLookup{Index: advertised[0]})
	require.NoError(t, err)
	p, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, "default", string(p.Key()), "without an index service every row's partition is returned")
}
