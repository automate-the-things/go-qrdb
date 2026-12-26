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

package engine

import (
	"testing"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNew_ReturnsEngine(t *testing.T) {
	provider := memory.NewDBProvider()
	eng := New(Config{Provider: provider})
	require.NotNil(t, eng)
	defer func() { _ = eng.Close() }()

	assert.NotNil(t, eng.Analyzer)
	assert.NotNil(t, eng.ProcessList)
	assert.NotNil(t, eng.MemoryManager)
}

func TestNew_CanExecuteQuery(t *testing.T) {
	provider := memory.NewDBProvider(
		memory.NewDatabase("testdb"),
	)
	eng := New(Config{Provider: provider})
	require.NotNil(t, eng)
	defer func() { _ = eng.Close() }()

	ctx := sql.NewEmptyContext()
	ctx.SetCurrentDatabase("testdb")

	schema, iter, _, err := eng.Query(ctx, "SELECT 1 AS result")
	require.NoError(t, err)
	require.NotNil(t, iter)
	defer func() { _ = iter.Close(ctx) }()

	assert.Len(t, schema, 1)
	assert.Equal(t, "result", schema[0].Name)

	row, err := iter.Next(ctx)
	require.NoError(t, err)
	assert.Equal(t, int8(1), row[0])
}

func TestNew_InvalidQueryReturnsError(t *testing.T) {
	provider := memory.NewDBProvider(
		memory.NewDatabase("testdb"),
	)
	eng := New(Config{Provider: provider})
	require.NotNil(t, eng)
	defer func() { _ = eng.Close() }()

	ctx := sql.NewEmptyContext()
	ctx.SetCurrentDatabase("testdb")

	_, _, _, err := eng.Query(ctx, "SELECTX INVALID SYNTAX")
	assert.Error(t, err)
}
