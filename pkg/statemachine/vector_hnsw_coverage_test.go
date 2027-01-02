//go:build raft && qrdb_vector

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

package statemachine

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// TestDefaultHNSWFactory exercises the default factory used by
// VectorStateMachine to create HNSW indexes. The factory returns an
// adapter implementing HNSWIndex over the concrete HNSW index from
// pkg/vector/hnsw, which is only compiled when the qrdb_vector build
// tag is set.
func TestDefaultHNSWFactory(t *testing.T) {
	t.Run("creates HNSW index with config", func(t *testing.T) {
		config := hnsw.DefaultConfig()

		idx, err := defaultHNSWFactory(config)
		require.NoError(t, err)
		require.NotNil(t, idx)

		assert.Equal(t, 0, idx.Size())

		err = idx.Add(1, []float32{0.1, 0.2, 0.3, 0.4})
		require.NoError(t, err)
		assert.Equal(t, 1, idx.Size())
	})

	t.Run("creates index with different distance metrics", func(t *testing.T) {
		for _, metric := range []hnsw.DistanceMetric{hnsw.L2Distance, hnsw.CosineDistance, hnsw.DotProductDistance} {
			config := hnsw.DefaultConfig()
			config.DistanceMetric = metric

			idx, err := defaultHNSWFactory(config)
			require.NoError(t, err)
			adapter, ok := idx.(*hnswIndexAdapter)
			require.True(t, ok, "factory returned %T", idx)
			assert.Equal(t, metric, adapter.idx.GetConfig().DistanceMetric)
		}
	})
}

// refusingBatchAdapter is a storage adapter whose vector storage refuses every
// batch of vectors.
type refusingBatchAdapter struct {
	*MockStorageAdapter
}

func (a refusingBatchAdapter) VectorStorage() vector.Storage {
	return refusingBatchStorage{a.MockStorageAdapter.VectorStorage()}
}

var errBatchRefused = errors.New("batch refused")

type refusingBatchStorage struct {
	vector.Storage
}

func (refusingBatchStorage) BatchUpsertVectors(context.Context, string, []*vector.VectorValue) error {
	return errBatchRefused
}

// TestVectorStateMachine_RefusedBatchLeavesTheHNSWIndex checks that a batch
// that is not stored changes nothing in the search index: a vector it was to
// overwrite keeps its value there, and a new one is not added.
func TestVectorStateMachine_RefusedBatchLeavesTheHNSWIndex(t *testing.T) {
	ctx := context.Background()
	adapter := NewMockStorageAdapter()
	vsm, err := NewVectorStateMachine(1, 1, "node1", adapter, nil, nil, nil, newTestLogger())
	require.NoError(t, err)
	vsm.namespaces["ns"] = &NamespaceState{Name: "ns", Dimension: 2}
	require.NoError(t, createTestNamespaceInStorage(adapter, "ns", 2))

	_, err = vsm.handleUpsert(ctx, &VectorCommand{Namespace: "ns", ID: 1, Vector: []float32{1, 0}})
	require.NoError(t, err)

	requireOnlyOldValue := func(t *testing.T) {
		t.Helper()
		results, err := vsm.getIndex("ns").Search([]float32{1, 0}, 10, 0)
		require.NoError(t, err)
		require.Equal(t, []HNSWSearchResult{{ID: 1, Distance: 0}}, results)
	}

	t.Run("refused by storage", func(t *testing.T) {
		vsm.adapter = refusingBatchAdapter{adapter}
		defer func() { vsm.adapter = adapter }()
		_, err := vsm.handleBatchUpsert(ctx, &VectorCommand{
			Namespace: "ns", IDs: []uint64{1, 2}, Vectors: [][]float32{{0, 5}, {0, 6}},
		})
		require.ErrorIs(t, err, errBatchRefused)
		requireOnlyOldValue(t)
	})
	t.Run("refused for a later vector's dimension", func(t *testing.T) {
		_, err := vsm.handleBatchUpsert(ctx, &VectorCommand{
			Namespace: "ns", IDs: []uint64{1, 2}, Vectors: [][]float32{{0, 5}, {0, 6, 7}},
		})
		require.Error(t, err)
		requireOnlyOldValue(t)
	})
}

// TestHnswIndexAdapter exercises the adapter methods (Add, Delete, Search,
// SaveSnapshot, LoadSnapshot, Reset) that wrap the concrete HNSW index.
func TestHnswIndexAdapter(t *testing.T) {
	t.Run("Add and Size", func(t *testing.T) {
		config := hnsw.DefaultConfig()

		idx, err := defaultHNSWFactory(config)
		require.NoError(t, err)

		err = idx.Add(1, []float32{0.1, 0.2, 0.3, 0.4})
		require.NoError(t, err)

		err = idx.Add(2, []float32{0.5, 0.6, 0.7, 0.8})
		require.NoError(t, err)

		assert.Equal(t, 2, idx.Size())
	})

	t.Run("Delete", func(t *testing.T) {
		config := hnsw.DefaultConfig()

		idx, err := defaultHNSWFactory(config)
		require.NoError(t, err)

		err = idx.Add(1, []float32{0.1, 0.2, 0.3, 0.4})
		require.NoError(t, err)

		err = idx.Delete(1)
		require.NoError(t, err)
		assert.Equal(t, 0, idx.Size())
	})

	t.Run("Search", func(t *testing.T) {
		config := hnsw.DefaultConfig()

		idx, err := defaultHNSWFactory(config)
		require.NoError(t, err)

		err = idx.Add(1, []float32{0.1, 0.2, 0.3, 0.4})
		require.NoError(t, err)

		err = idx.Add(2, []float32{0.5, 0.6, 0.7, 0.8})
		require.NoError(t, err)

		results, err := idx.Search([]float32{0.1, 0.2, 0.3, 0.4}, 2, 100)
		require.NoError(t, err)
		require.Len(t, results, 2)
		assert.Equal(t, uint64(1), results[0].ID)
		assert.Equal(t, uint64(2), results[1].ID)
	})

	t.Run("Add replaces the value of a stored vector", func(t *testing.T) {
		idx, err := defaultHNSWFactory(hnsw.DefaultConfig())
		require.NoError(t, err)

		require.NoError(t, idx.Add(1, []float32{0, 0}))
		require.NoError(t, idx.Add(2, []float32{5, 5}))
		require.NoError(t, idx.Add(1, []float32{10, 10}))
		assert.Equal(t, 2, idx.Size())

		results, err := idx.Search([]float32{10, 10}, 1, 100)
		require.NoError(t, err)
		assert.Equal(t, []HNSWSearchResult{{ID: 1}}, results)
	})

	t.Run("SaveSnapshot and LoadSnapshot", func(t *testing.T) {
		config := hnsw.DefaultConfig()

		idx, err := defaultHNSWFactory(config)
		require.NoError(t, err)

		err = idx.Add(1, []float32{0.1, 0.2, 0.3, 0.4})
		require.NoError(t, err)

		var buf bytes.Buffer
		err = idx.SaveSnapshot(&buf)
		require.NoError(t, err)
		assert.Greater(t, buf.Len(), 0)

		idx2, err := defaultHNSWFactory(config)
		require.NoError(t, err)

		err = idx2.LoadSnapshot(&buf)
		require.NoError(t, err)
		assert.Equal(t, 1, idx2.Size())
		results, err := idx2.Search([]float32{0.1, 0.2, 0.3, 0.4}, 1, 100)
		require.NoError(t, err)
		require.Len(t, results, 1)
		assert.Equal(t, uint64(1), results[0].ID)
	})

	t.Run("Reset", func(t *testing.T) {
		config := hnsw.DefaultConfig()

		idx, err := defaultHNSWFactory(config)
		require.NoError(t, err)

		err = idx.Add(1, []float32{0.1, 0.2, 0.3, 0.4})
		require.NoError(t, err)
		assert.Equal(t, 1, idx.Size())

		err = idx.Reset()
		require.NoError(t, err)
		assert.Equal(t, 0, idx.Size())
	})
}
