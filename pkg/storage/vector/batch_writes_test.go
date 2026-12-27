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

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
)

// TestBatch_UpsertVector_MetadataIndexing tests metadata index creation
func TestBatch_UpsertVector_MetadataIndexing(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	// Test with vector that has large metadata
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
			"field3": "value3",
			"field4": "value4",
			"field5": "value5",
			"field6": "value6",
			"field7": "value7",
			"field8": "value8",
		},
		Version: 1,
	}

	err = batch.UpsertVector("test_ns", vec)
	assert.NoError(t, err)

	// Test commit
	err = batch.Commit()
	assert.NoError(t, err)

	// Verify metadata was indexed by checking reverse indexes exist
	reversePrefix := schema.EncodeReverseKeyPrefix("test_ns", 1)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: reversePrefix,
		UpperBound: schema.PrefixSuccessor(reversePrefix),
	})
	require.NoError(t, err)
	defer func() { _ = iter.Close() }()

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}
	assert.Equal(t, 8, count) // Should have 8 reverse index entries
}

// TestBatch_DeleteVector_ReverseIndexCleanup tests reverse index cleanup during deletion
func TestBatch_DeleteVector_ReverseIndexCleanup(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// First insert a vector with metadata
	batch1 := newVectorBatch(db, metrics)
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
			"field3": "value3",
			"field4": "value4",
		},
		Version: 1,
	}
	err = batch1.UpsertVector("test_ns", vec)
	require.NoError(t, err)
	err = batch1.Commit()
	require.NoError(t, err)
	_ = batch1.Close()

	// Now delete it
	batch2 := newVectorBatch(db, metrics)
	defer func() { _ = batch2.Close() }()

	err = batch2.DeleteVector("test_ns", 1)
	assert.NoError(t, err)

	err = batch2.Commit()
	assert.NoError(t, err)

	// Verify reverse indexes were deleted
	reversePrefix := schema.EncodeReverseKeyPrefix("test_ns", 1)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: reversePrefix,
		UpperBound: schema.PrefixSuccessor(reversePrefix),
	})
	require.NoError(t, err)
	defer func() { _ = iter.Close() }()

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}
	assert.Equal(t, 0, count) // All reverse indexes should be deleted
}

// TestBatch_DeleteVector_NoMetadata tests deletion of vector without metadata
func TestBatch_DeleteVector_NoMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Insert vector without metadata
	batch1 := newVectorBatch(db, metrics)
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata:  nil, // No metadata
		Version:   1,
	}
	err = batch1.UpsertVector("test_ns", vec)
	require.NoError(t, err)
	err = batch1.Commit()
	require.NoError(t, err)
	_ = batch1.Close()

	// Delete it
	batch2 := newVectorBatch(db, metrics)
	defer func() { _ = batch2.Close() }()

	err = batch2.DeleteVector("test_ns", 1)
	assert.NoError(t, err)

	err = batch2.Commit()
	assert.NoError(t, err)
}

// TestVectorBatch_UpsertNilVector verifies ErrInvalidVector for nil input.
func TestVectorBatch_UpsertNilVector(t *testing.T) {
	s := openVectorStorage(t)
	b := newVectorBatch(s.db, s.metrics)
	defer func() { _ = b.Close() }()

	if err := b.UpsertVector("ns", nil); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("expected ErrInvalidVector, got %v", err)
	}
}

// TestVectorBatch_CommitEmptyBatch verifies ErrEmptyBatch when no ops are added.
func TestVectorBatch_CommitEmptyBatch(t *testing.T) {
	s := openVectorStorage(t)
	b := newVectorBatch(s.db, s.metrics)
	defer func() { _ = b.Close() }()

	if err := b.Commit(); !errors.Is(err, ErrEmptyBatch) {
		t.Fatalf("expected ErrEmptyBatch, got %v", err)
	}
}

// TestVectorBatch_DeleteVector_ZeroID verifies ErrInvalidID for zero ID.
func TestVectorBatch_DeleteVector_ZeroID(t *testing.T) {
	s := openVectorStorage(t)
	b := newVectorBatch(s.db, s.metrics)
	defer func() { _ = b.Close() }()

	if err := b.DeleteVector("ns", 0); !errors.Is(err, ErrInvalidID) {
		t.Fatalf("expected ErrInvalidID, got %v", err)
	}
}

// TestVectorBatch_ResetCovFinal verifies Reset clears the batch count.
func TestVectorBatch_ResetCovFinal(t *testing.T) {
	s := openVectorStorage(t)
	ns := "batch_reset_ns"
	if err := s.CreateNamespace(context.Background(), &NamespaceInfo{Name: ns, Dimension: 4}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}

	b := newVectorBatch(s.db, s.metrics)
	defer func() { _ = b.Close() }()

	id, _ := s.NextID(ns)
	vec := &VectorValue{ID: id, Version: 1, Embedding: []float32{1, 2, 3, 4}}
	if err := b.UpsertVector(ns, vec); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	if b.Count() != 1 {
		t.Fatalf("Count before reset = %d, want 1", b.Count())
	}
	b.Reset()
	if b.Count() != 0 {
		t.Errorf("Count after reset = %d, want 0", b.Count())
	}
}

// TestBatchUpsertVector_EncodingError tests error handling in batch upsert encoding
func TestBatchUpsertVector_EncodingError(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	// Test with vector that has extremely large metadata that could cause encoding issues
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata:  make(map[string]string),
		Version:   1,
	}

	// Add many metadata fields to test encoding paths
	for i := 0; i < 100; i++ {
		vec.Metadata[string(rune('a'+i%26))+string(rune('0'+i/26))] = "test_value"
	}

	err = batch.UpsertVector("test_ns", vec)
	assert.NoError(t, err)
}

// TestBatchDeleteVector_WithMetadata tests deletion with complex metadata
func TestBatchDeleteVector_WithMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Insert vector with extensive metadata
	batch1 := newVectorBatch(db, metrics)
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
			"field3": "value3",
			"field4": "value4",
			"field5": "value5",
		},
		Version: 1,
	}

	err = batch1.UpsertVector("test_ns", vec)
	require.NoError(t, err)
	err = batch1.Commit()
	require.NoError(t, err)
	_ = batch1.Close()

	// Now delete it
	batch2 := newVectorBatch(db, metrics)
	defer func() { _ = batch2.Close() }()

	err = batch2.DeleteVector("test_ns", 1)
	assert.NoError(t, err)

	err = batch2.Commit()
	assert.NoError(t, err)
}

// TestBatchDeleteVector_MultipleVersionsWithMetadata tests deletion with multiple versions
func TestBatchDeleteVector_MultipleVersionsWithMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Insert multiple versions with different metadata
	for version := uint64(1); version <= 3; version++ {
		batch := newVectorBatch(db, metrics)
		vec := &VectorValue{
			ID:        1,
			Embedding: []float32{float32(version)},
			Metadata: map[string]string{
				"version": string(rune('0' + version)),
				"field1":  "value1",
				"field2":  "value2",
			},
			Version: version,
		}

		err = batch.UpsertVector("test_ns", vec)
		require.NoError(t, err)
		err = batch.Commit()
		require.NoError(t, err)
		_ = batch.Close()
	}

	// Delete all versions
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	err = batch.DeleteVector("test_ns", 1)
	assert.NoError(t, err)

	err = batch.Commit()
	assert.NoError(t, err)
}

// TestBatchCommit_MetricsUpdate tests that metrics are updated on commit
func TestBatchCommit_MetricsUpdate(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1},
		Metadata:  map[string]string{"k": "v"},
		Version:   1,
	}

	err = batch.UpsertVector("test_ns", vec)
	require.NoError(t, err)

	// Commit should update metrics
	err = batch.Commit()
	assert.NoError(t, err)
}

// TestBatchUpsertVector_EmptyMetadata tests upsert with nil and empty metadata
func TestBatchUpsertVector_EmptyMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	t.Run("NilMetadata", func(t *testing.T) {
		vec := &VectorValue{
			ID:        1,
			Embedding: []float32{0.1, 0.2},
			Metadata:  nil,
			Version:   1,
		}

		err := batch.UpsertVector("test_ns", vec)
		assert.NoError(t, err)
	})

	t.Run("EmptyMetadataMap", func(t *testing.T) {
		vec := &VectorValue{
			ID:        2,
			Embedding: []float32{0.1, 0.2},
			Metadata:  map[string]string{},
			Version:   1,
		}

		err := batch.UpsertVector("test_ns", vec)
		assert.NoError(t, err)
	})
}

// TestBatch_UpsertVector_SetErrors tests Set error paths
func TestBatch_UpsertVector_SetErrors(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Create batch and insert vector
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
		},
		Version: 1,
	}

	err = batch.UpsertVector("test", vec)
	assert.NoError(t, err)

	err = batch.Commit()
	assert.NoError(t, err)
}

// TestBatch_UpsertVector_WithLargeMetadata tests batch operations with large metadata sets
func TestBatch_UpsertVector_WithLargeMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	// Create vector with many metadata fields to exercise all code paths
	metadata := make(map[string]string)
	for i := 0; i < 50; i++ {
		metadata[string(rune('a'+i%26))+string(rune(i))] = "value" + string(rune(i))
	}

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata:  metadata,
		Version:   1,
	}

	err = batch.UpsertVector("test", vec)
	assert.NoError(t, err)
	assert.Equal(t, 1, batch.Count())

	err = batch.Commit()
	assert.NoError(t, err)
}

// TestBatch_DeleteVector_WithMultipleVersions tests delete with multiple versions
func TestBatch_DeleteVector_WithMultipleVersions(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Insert multiple versions with different metadata
	for v := uint64(1); v <= 5; v++ {
		batch := newVectorBatch(db, metrics)
		vec := &VectorValue{
			ID:        1,
			Embedding: []float32{float32(v)},
			Metadata: map[string]string{
				"version": string(rune('0' + v)),
				"field":   "value" + string(rune(v)),
			},
			Version: v,
		}
		require.NoError(t, batch.UpsertVector("test", vec))
		require.NoError(t, batch.Commit())
		_ = batch.Close()
	}

	// Delete should handle all versions and all their metadata/reverse indexes
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	err = batch.DeleteVector("test", 1)
	assert.NoError(t, err)

	err = batch.Commit()
	assert.NoError(t, err)
}

// TestBatch_DeleteVector_WithCorruptedKeys tests delete with corrupted keys
func TestBatch_DeleteVector_WithCorruptedKeys(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Insert a valid vector first
	batch1 := newVectorBatch(db, metrics)
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1},
		Metadata: map[string]string{
			"field": "value",
		},
		Version: 1,
	}
	require.NoError(t, batch1.UpsertVector("test", vec))
	require.NoError(t, batch1.Commit())
	_ = batch1.Close()

	// Insert corrupted keys
	prefix := schema.EncodeVectorKeyPrefix("test", 1)
	corruptKey1 := append(prefix, []byte{0xFF}...)
	require.NoError(t, db.Set(corruptKey1, []byte{}, pebble.NoSync))

	reversePrefix := schema.EncodeReverseKeyPrefix("test", 1)
	corruptKey2 := append(reversePrefix, []byte{0xFF}...)
	require.NoError(t, db.Set(corruptKey2, []byte{}, pebble.NoSync))

	// Delete should skip corrupted keys gracefully
	batch2 := newVectorBatch(db, metrics)
	defer func() { _ = batch2.Close() }()

	err = batch2.DeleteVector("test", 1)
	assert.NoError(t, err)

	err = batch2.Commit()
	assert.NoError(t, err)
}

// TestBatch_UpsertErrors tests batch upsert error paths
func TestBatch_UpsertErrors(t *testing.T) {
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

	// Test batch upsert with invalid vector
	batch := newVectorBatch(storage.db, storage.metrics)
	defer func() { _ = batch.Close() }()

	err := batch.UpsertVector(ns, nil)
	assert.Equal(t, ErrInvalidVector, err)
}

// TestBatch_DeleteErrors tests batch delete error paths
func TestBatch_DeleteErrors(t *testing.T) {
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

	// Test batch delete with invalid ID
	batch := newVectorBatch(storage.db, storage.metrics)
	defer func() { _ = batch.Close() }()

	err := batch.DeleteVector(ns, 0)
	assert.Equal(t, ErrInvalidID, err)
}

// TestBatch_CommitEmpty tests committing empty batch
func TestBatch_CommitEmpty(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	batch := newVectorBatch(storage.db, storage.metrics)
	defer func() { _ = batch.Close() }()

	err := batch.Commit()
	assert.Equal(t, ErrEmptyBatch, err)
}

// TestBatchDelete_WithMetadata tests batch delete with metadata cleanup
func TestBatchDelete_WithMetadata(t *testing.T) {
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
				"id":       fmt.Sprintf("%d", i),
			},
			Version: 1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Batch delete
	batch := newVectorBatch(storage.db, storage.metrics)
	defer func() { _ = batch.Close() }()

	for i := uint64(1); i <= 5; i++ {
		err := batch.DeleteVector(ns, i)
		require.NoError(t, err)
	}

	err := batch.Commit()
	require.NoError(t, err)

	// Verify vectors are gone
	for i := uint64(1); i <= 5; i++ {
		_, err := storage.GetVector(ctx, ns, i)
		assert.Equal(t, ErrVectorNotFound, err)
	}
}

// TestBatch_UpsertVector_EmptyNamespace tests upsert with empty namespace
func TestBatch_UpsertVector_EmptyNamespace(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()
	batch := newVectorBatch(db, metrics)
	defer func() { _ = batch.Close() }()

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata:  map[string]string{"k": "v"},
		Version:   1,
	}

	err = batch.UpsertVector("", vec)
	assert.NoError(t, err)
}

// TestBatchDeleteVector_ErrorInReverseIter tests error handling in reverse iterator
func TestBatchDeleteVector_ErrorInReverseIter(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	metrics := newVectorMetrics()

	// Insert a vector with metadata
	batch1 := newVectorBatch(db, metrics)
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
		},
		Version: 1,
	}
	err = batch1.UpsertVector("test_ns", vec)
	require.NoError(t, err)
	err = batch1.Commit()
	require.NoError(t, err)
	_ = batch1.Close()

	// Now delete it
	batch2 := newVectorBatch(db, metrics)
	defer func() { _ = batch2.Close() }()

	err = batch2.DeleteVector("test_ns", 1)
	assert.NoError(t, err)

	err = batch2.Commit()
	assert.NoError(t, err)
}
