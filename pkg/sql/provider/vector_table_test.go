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
	"io"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// VectorsTable tests
// ---------------------------------------------------------------------------

func TestNewVectorsTable(t *testing.T) {
	tbl := NewVectorsTable()

	require.NotNil(t, tbl)
	assert.Equal(t, "qrdb_vector_vectors", tbl.Name())
	assert.Equal(t, "qrdb_vector_vectors", tbl.String())
}

func TestVectorsTable_Schema(t *testing.T) {
	tbl := NewVectorsTable()

	schema := tbl.Schema(newTestContext())

	require.Len(t, schema, 3)

	assert.Equal(t, "id", schema[0].Name)
	assert.True(t, schema[0].PrimaryKey)
	assert.False(t, schema[0].Nullable)
	assert.Equal(t, "qrdb_vector_vectors", schema[0].Source)

	assert.Equal(t, "embedding", schema[1].Name)
	assert.False(t, schema[1].PrimaryKey)
	assert.False(t, schema[1].Nullable)
	assert.Equal(t, "qrdb_vector_vectors", schema[1].Source)

	assert.Equal(t, "metadata", schema[2].Name)
	assert.False(t, schema[2].PrimaryKey)
	assert.True(t, schema[2].Nullable)
	assert.Equal(t, "qrdb_vector_vectors", schema[2].Source)
}

func TestVectorsTable_Collation(t *testing.T) {
	tbl := NewVectorsTable()
	assert.Equal(t, sqle.Collation_Default, tbl.Collation())
}

func TestVectorsTable_Partitions(t *testing.T) {
	tbl := NewVectorsTable()
	ctx := newTestContext()

	iter, err := tbl.Partitions(ctx)
	require.NoError(t, err)

	p, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, []byte("qrdb_vector_vectors"), p.Key())

	_, err = iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestVectorsTable_PartitionRows_Empty(t *testing.T) {
	tbl := NewVectorsTable()
	ctx := newTestContext()

	iter, err := tbl.PartitionRows(ctx, &vectorsPartition{})
	require.NoError(t, err)

	_, err = iter.Next(ctx)
	assert.ErrorIs(t, err, io.EOF)
}

func TestVectorsPartition_Key(t *testing.T) {
	p := &vectorsPartition{}
	assert.Equal(t, []byte("qrdb_vector_vectors"), p.Key())
}
