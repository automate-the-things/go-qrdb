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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAdapter_ScanNamespace_NilAndEmptyOptions tests scan with various options
func TestAdapter_ScanNamespace_NilAndEmptyOptions(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	storage, err := NewPebbleVectorStorage(config, &testLogger{})
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	nsInfo := &NamespaceInfo{
		Name:      "scan_opts",
		CreatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, nsInfo)
	require.NoError(t, err)

	// Insert vectors
	for i := uint64(1); i <= 10; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: []float32{float32(i)},
			Metadata:  map[string]string{"key": "value"},
			Version:   1,
		}
		err = storage.UpsertVector(ctx, "scan_opts", vec)
		require.NoError(t, err)
	}

	t.Run("NilOptions", func(t *testing.T) {
		results, err := storage.ScanNamespace(ctx, "scan_opts", nil)
		assert.NoError(t, err)
		assert.NotEmpty(t, results)
	})

	t.Run("WithLimit", func(t *testing.T) {
		results, err := storage.ScanNamespace(ctx, "scan_opts", &ScanOptions{Limit: 5})
		assert.NoError(t, err)
		assert.Len(t, results, 5)
	})

	t.Run("WithOffsetAndLimit", func(t *testing.T) {
		results, err := storage.ScanNamespace(ctx, "scan_opts", &ScanOptions{Limit: 3, Offset: 2})
		assert.NoError(t, err)
		assert.Len(t, results, 3)
	})
}

// TestScanByMetadata_WithOffsetAndLimit verifies offset and limit scan options.
func TestScanByMetadata_WithOffsetAndLimit(t *testing.T) {
	s := openVectorStorage(t)
	ns := "scan_opts_ns"

	ctx := context.Background()
	if err := s.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 2}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}

	for i := 0; i < 5; i++ {
		id, _ := s.NextID(ns)
		vec := &VectorValue{
			ID:        id,
			Version:   1,
			Embedding: []float32{float32(i), float32(i)},
			Metadata:  map[string]string{"tag": "blue"},
		}
		if err := s.UpsertVector(ctx, ns, vec); err != nil {
			t.Fatalf("UpsertVector: %v", err)
		}
	}

	// offset=1, limit=2 — should return 2 entries
	results, err := s.ScanByMetadata(ctx, ns, "tag", "blue", &ScanOptions{Offset: 1, Limit: 2})
	if err != nil {
		t.Fatalf("ScanByMetadata: %v", err)
	}
	if len(results) != 2 {
		t.Errorf("expected 2 results, got %d", len(results))
	}
}

// TestScanNamespace_WithScanOptions verifies offset and limit in ScanNamespace.
func TestScanNamespace_WithScanOptions(t *testing.T) {
	s := openVectorStorage(t)
	ns := "scan_ns_opts"

	ctx := context.Background()
	if err := s.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 2}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}

	for i := 0; i < 5; i++ {
		id, _ := s.NextID(ns)
		vec := &VectorValue{
			ID:        id,
			Version:   1,
			Embedding: []float32{float32(i), float32(i + 1)},
		}
		if err := s.UpsertVector(ctx, ns, vec); err != nil {
			t.Fatalf("UpsertVector: %v", err)
		}
	}

	results, err := s.ScanNamespace(ctx, ns, &ScanOptions{Offset: 1, Limit: 2})
	if err != nil {
		t.Fatalf("ScanNamespace: %v", err)
	}
	if len(results) != 2 {
		t.Errorf("expected 2 results with limit, got %d", len(results))
	}
}

// TestScanByMetadata_NoResults tests scanning with no matching results
func TestScanByMetadata_NoResults(t *testing.T) {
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

	// Scan for non-existent metadata
	results, err := storage.ScanByMetadata(ctx, ns, "nonexistent", "value", nil)
	require.NoError(t, err)
	assert.Empty(t, results)
}

// TestScanByMultipleFilters_MetadataNotFound tests filtering with non-matching metadata
func TestScanByMultipleFilters_MetadataNotFound(t *testing.T) {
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

	// Insert vectors with metadata
	for i := uint64(1); i <= 5; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata: map[string]string{
				"category": "test",
			},
			Version: 1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Scan with filters that require a missing metadata field
	filters := []MetadataFilter{
		{Field: "category", Value: "test", Operator: FilterEqual},
		{Field: "missing_field", Value: "value", Operator: FilterEqual},
	}
	results, err := storage.ScanByMultipleFilters(ctx, ns, filters, nil)
	require.NoError(t, err)
	assert.Empty(t, results) // Should be empty because missing_field doesn't exist
}

// TestScanByMetadata_OffsetLimitCombinations tests scan with various offset/limit combinations
func TestScanByMetadata_OffsetLimitCombinations(t *testing.T) {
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

	// Insert 20 vectors
	for i := uint64(1); i <= 20; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata: map[string]string{
				"category": "test",
			},
			Version: 1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Test offset without limit
	results, err := storage.ScanByMetadata(ctx, ns, "category", "test", &ScanOptions{Offset: 10})
	require.NoError(t, err)
	assert.Len(t, results, 10)

	// Test limit without offset
	results, err = storage.ScanByMetadata(ctx, ns, "category", "test", &ScanOptions{Limit: 5})
	require.NoError(t, err)
	assert.Len(t, results, 5)

	// Test offset + limit
	results, err = storage.ScanByMetadata(ctx, ns, "category", "test", &ScanOptions{Offset: 15, Limit: 10})
	require.NoError(t, err)
	assert.Len(t, results, 5) // Only 5 left after offset 15

	// Test no options
	results, err = storage.ScanByMetadata(ctx, ns, "category", "test", nil)
	require.NoError(t, err)
	assert.Len(t, results, 20)
}

// TestScanByMetadata_PaginationPaths tests scanning with limit and offset
func TestScanByMetadata_PaginationPaths(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "scan_pagination_paths"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vectors with same metadata field
	for i := uint64(1); i <= 20; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata: map[string]string{
				"category": "test",
				"index":    string(rune('0' + i%10)),
			},
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
			Version:   1,
		}
		require.NoError(t, storage.UpsertVector(ctx, ns, vec))
	}

	// Scan with limit
	opts := &ScanOptions{Limit: 5}
	results, err := storage.ScanByMetadata(ctx, ns, "category", "test", opts)
	assert.NoError(t, err)
	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, scanOrderIDs(results))

	// Scan with offset
	opts2 := &ScanOptions{Limit: 5, Offset: 5}
	results2, err := storage.ScanByMetadata(ctx, ns, "category", "test", opts2)
	assert.NoError(t, err)
	assert.Equal(t, []uint64{6, 7, 8, 9, 10}, scanOrderIDs(results2))

	// Scan all
	opts3 := &ScanOptions{Limit: -1}
	results3, err := storage.ScanByMetadata(ctx, ns, "category", "test", opts3)
	assert.NoError(t, err)
	assert.Equal(t, 20, len(results3))
}

// TestScanNamespace_PaginationPaths tests namespace scanning
func TestScanNamespace_PaginationPaths(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "scan_ns_pages"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vectors
	for i := uint64(1); i <= 15; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Metadata:  map[string]string{"id": string(rune('0' + i%10))},
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
			Version:   1,
		}
		require.NoError(t, storage.UpsertVector(ctx, ns, vec))
	}

	// Scan with limit
	opts := &ScanOptions{Limit: 10}
	results, err := storage.ScanNamespace(ctx, ns, opts)
	assert.NoError(t, err)
	assert.Len(t, results, 10)

	// Scan with offset
	opts2 := &ScanOptions{Limit: 5, Offset: 10}
	results2, err := storage.ScanNamespace(ctx, ns, opts2)
	assert.NoError(t, err)
	assert.Equal(t, []uint64{11, 12, 13, 14, 15}, scanOrderIDs(results2))
}
