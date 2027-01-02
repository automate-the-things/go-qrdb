// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package vector

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
)

// seedNamespace creates a namespace and adds a vector, returning the vector ID.
func seedNamespace(t *testing.T, s *PebbleVectorStorage, ns string) uint64 {
	t.Helper()
	ctx := context.Background()
	err := s.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	if err != nil && !errors.Is(err, ErrNamespaceExists) {
		t.Fatalf("CreateNamespace(%q): %v", ns, err)
	}

	id, err := s.NextID(ns)
	if err != nil {
		t.Fatalf("NextID: %v", err)
	}

	vec := &VectorValue{
		ID:        id,
		Version:   1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"color": "red"},
	}
	if err := s.UpsertVector(ctx, ns, vec); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	return id
}

// TestAdapter_BatchAllocateIDs_EdgeCases tests ID allocation edge cases
func TestAdapter_BatchAllocateIDs_EdgeCases(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "test_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err := storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	t.Run("AllocateZeroIDs", func(t *testing.T) {
		ids, err := storage.BatchAllocateIDs("test_ns", 0)
		assert.Error(t, err)
		assert.Nil(t, ids)
	})

	t.Run("AllocateNegativeCount", func(t *testing.T) {
		ids, err := storage.BatchAllocateIDs("test_ns", -1)
		assert.Error(t, err)
		assert.Nil(t, ids)
	})

	t.Run("AllocateFromNonExistentNamespace", func(t *testing.T) {
		ids, err := storage.BatchAllocateIDs("nonexistent", 5)
		assert.Error(t, err)
		assert.Nil(t, ids)
	})

	t.Run("AllocateLargeCount", func(t *testing.T) {
		ids, err := storage.BatchAllocateIDs("test_ns", 1000)
		assert.NoError(t, err)
		assert.NotNil(t, ids)
		assert.Equal(t, 1000, len(ids))

		// Verify IDs are sequential
		for i := 1; i < len(ids); i++ {
			assert.Equal(t, ids[i-1]+1, ids[i])
		}
	})
}

// TestAdapter_NextID_ClosedStorage tests NextID on closed storage
func TestAdapter_NextID_ClosedStorage(t *testing.T) {
	storage, cleanup := setupStorage(t)
	cleanup() // Close immediately

	id, err := storage.NextID("test_ns")
	assert.Error(t, err)
	assert.Equal(t, uint64(0), id)
	assert.Equal(t, ErrStorageClosed, err)
}

// TestAdapter_GetStats_EmptyNamespace tests stats on empty namespace
func TestAdapter_GetStats_EmptyNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	// Create namespace but don't add any vectors
	info := &NamespaceInfo{
		Name:      "empty_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err := storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	stats, err := storage.GetStats(ctx, "empty_ns")
	assert.NoError(t, err)
	assert.NotNil(t, stats)
	assert.Equal(t, uint64(0), stats.Count)
}

// TestAdapter_DeleteNamespace_WithVectors tests namespace deletion with existing vectors
func TestAdapter_DeleteNamespace_WithVectors(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "test_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err := storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Add multiple vectors with metadata
	for i := 1; i <= 5; i++ {
		vec := &VectorValue{
			ID:        uint64(i),
			Embedding: []float32{0.1, 0.2, 0.3},
			Metadata: map[string]string{
				"field1": "value1",
				"field2": "value2",
			},
			Version: 1,
		}
		err = storage.UpsertVector(ctx, "test_ns", vec)
		require.NoError(t, err)
	}

	// Delete namespace with all vectors
	err = storage.DeleteNamespace(ctx, "test_ns")
	assert.NoError(t, err)

	// Verify namespace is gone from info
	_, err = storage.GetNamespaceInfo(ctx, "test_ns")
	assert.Error(t, err)
	assert.Equal(t, ErrNamespaceNotFound, err)
}

// TestAdapter_NextID_NonExistentNamespace tests NextID on non-existent namespace
func TestAdapter_NextID_NonExistentNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	id, err := storage.NextID("nonexistent")
	assert.Error(t, err)
	assert.Equal(t, uint64(0), id)
	assert.Equal(t, ErrNamespaceNotFound, err)
}

// TestAdapter_BatchAllocateIDs_ClosedStorage tests BatchAllocateIDs on closed storage
func TestAdapter_BatchAllocateIDs_ClosedStorage(t *testing.T) {
	storage, cleanup := setupStorage(t)
	cleanup() // Close immediately

	ids, err := storage.BatchAllocateIDs("test_ns", 10)
	assert.Error(t, err)
	assert.Nil(t, ids)
	assert.Equal(t, ErrStorageClosed, err)
}

// TestGetNamespaceInfo_WithStats verifies GetNamespaceInfo returns accurate stats-enriched info.
func TestGetNamespaceInfo_WithStats(t *testing.T) {
	s := openVectorStorage(t)
	ns := "gni_stats_ns"
	seedNamespace(t, s, ns)

	ctx := context.Background()
	info, err := s.GetNamespaceInfo(ctx, ns)
	if err != nil {
		t.Fatalf("GetNamespaceInfo: %v", err)
	}
	if info == nil {
		t.Fatal("expected non-nil info")
	}
	if info.Name != ns {
		t.Errorf("Name = %q, want %q", info.Name, ns)
	}
}

// TestGetStats_EmptyNamespace tests getting stats for empty namespace
func TestGetStats_EmptyNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "empty"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	stats, err := storage.GetStats(ctx, ns)
	require.NoError(t, err)
	assert.NotNil(t, stats)
	assert.Equal(t, ns, stats.Namespace)
	assert.Equal(t, uint64(0), stats.Count)
	assert.Equal(t, uint64(0), stats.SizeBytes)
}

// TestGetStats_WithData tests getting stats with actual data
func TestGetStats_WithData(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vectors
	for i := uint64(1); i <= 10; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata: map[string]string{
				"id": fmt.Sprintf("%d", i),
			},
			Version: 1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Get stats
	stats, err := storage.GetStats(ctx, ns)
	require.NoError(t, err)
	assert.NotNil(t, stats)
	assert.Equal(t, ns, stats.Namespace)
	assert.Greater(t, stats.Count, uint64(0))
	assert.Greater(t, stats.SizeBytes, uint64(0))
}

// TestCreateNamespace_Paths tests namespace creation paths
func TestCreateNamespace_Paths(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	t.Run("CreateAndVerify", func(t *testing.T) {
		ns := "create_verify"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 256,
			CreatedAt: time.Now().Unix(),
		}
		err := storage.CreateNamespace(ctx, nsInfo)
		assert.NoError(t, err)

		// Verify it's in cache
		storage.nsMu.RLock()
		_, exists := storage.nsCache[ns]
		storage.nsMu.RUnlock()
		assert.True(t, exists)
	})

	t.Run("CreateDuplicateError", func(t *testing.T) {
		ns := "duplicate_ns"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 128,
			CreatedAt: time.Now().Unix(),
		}
		err := storage.CreateNamespace(ctx, nsInfo)
		assert.NoError(t, err)

		// Try to create again
		err = storage.CreateNamespace(ctx, nsInfo)
		assert.Error(t, err)
		assert.Equal(t, ErrNamespaceExists, err)
	})
}

// TestDeleteNamespace_WithVectorsData tests deleting namespace with data
func TestDeleteNamespace_WithVectorsData(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "delete_with_vecs"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vectors
	for i := uint64(1); i <= 10; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata:  map[string]string{"key": "value"},
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
			Version:   1,
		}
		require.NoError(t, storage.UpsertVector(ctx, ns, vec))
	}

	// Delete namespace
	err := storage.DeleteNamespace(ctx, ns)
	assert.NoError(t, err)

	// Verify namespace is gone
	storage.nsMu.RLock()
	_, exists := storage.nsCache[ns]
	storage.nsMu.RUnlock()
	assert.False(t, exists)
	assert.Zero(t, countPrefix(t, storage.db, schema.EncodeNamespacePrefix(ns)))
}

// TestGetStats_CompletePath tests statistics gathering
func TestGetStats_CompletePath(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "stats_complete"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vectors
	for i := uint64(1); i <= 5; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata:  map[string]string{"key": string(rune('0' + i))},
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
			Version:   1,
		}
		require.NoError(t, storage.UpsertVector(ctx, ns, vec))
	}

	// Get stats
	stats, err := storage.GetStats(ctx, ns)
	assert.NoError(t, err)
	assert.NotNil(t, stats)
	assert.Equal(t, ns, stats.Namespace)
	assert.Equal(t, uint64(5), stats.Count)
}

// TestGetStats_WithVectors tests stats for namespace with vectors
func TestGetStats_WithVectors(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "stats_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Insert some vectors
	for i := 1; i <= 10; i++ {
		vec := &VectorValue{
			ID:        uint64(i),
			Embedding: []float32{0.1, 0.2, 0.3},
			Metadata:  map[string]string{"id": string(rune('0' + i%10))},
			Version:   1,
		}
		err = storage.UpsertVector(ctx, "stats_ns", vec)
		require.NoError(t, err)
	}

	// Get stats
	stats, err := storage.GetStats(ctx, "stats_ns")
	assert.NoError(t, err)
	assert.NotNil(t, stats)
	assert.Equal(t, uint64(10), stats.Count)
}
