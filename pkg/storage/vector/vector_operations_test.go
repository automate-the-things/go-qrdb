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

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
)

// TestUpsertVector_VersionUpdatePath tests updating vectors (version > 1)
func TestUpsertVector_VersionUpdatePath(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "update_path"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert initial vector with metadata
	vec1 := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
		},
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
		Version:   1,
	}
	require.NoError(t, storage.UpsertVector(ctx, ns, vec1))

	// Update with version 2 - should delete old metadata indexes
	vec2 := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata: map[string]string{
			"field1": "value1_updated",
			"field3": "value3",
		},
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
		Version:   2,
	}
	err := storage.UpsertVector(ctx, ns, vec2)
	assert.NoError(t, err)
	requireIndexedFields(t, storage, ns, "field1=value1_updated", "field3=value3")

	// Update with version 3
	vec3 := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata: map[string]string{
			"field4": "value4",
		},
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
		Version:   3,
	}
	err = storage.UpsertVector(ctx, ns, vec3)
	assert.NoError(t, err)
	requireIndexedFields(t, storage, ns, "field4=value4")

	// Verify latest version
	retrieved, err := storage.GetVector(ctx, ns, 1)
	assert.NoError(t, err)
	assert.NotNil(t, retrieved)
	assert.Equal(t, uint64(3), retrieved.Version)
}

// TestGetVector_Metrics tests repeated GetVector calls on a storage that records metrics
func TestGetVector_Metrics(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "get_metrics"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vector
	vec := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata:  map[string]string{"key": "value"},
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
		Version:   1,
	}
	require.NoError(t, storage.UpsertVector(ctx, ns, vec))

	// The store counts into a counter of the current registry, and every read
	// is counted once
	own := *storage.metrics
	own.getOps = metrics.NewCounter(metrics.CounterOpts{Namespace: "qrdb_test", Name: "vector_get_operations_total"})
	storage.metrics = &own
	before := vectorGetOps(t)
	for i := 0; i < 5; i++ {
		retrieved, err := storage.GetVector(ctx, ns, 1)
		assert.NoError(t, err)
		assert.NotNil(t, retrieved)
	}
	assert.Equal(t, before+5, vectorGetOps(t))
}

// TestDeleteVector_MetadataCleanup tests DeleteVector with metadata cleanup
func TestDeleteVector_MetadataCleanup(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "delete_meta_cleanup"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Insert vector with extensive metadata
	vec := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata: map[string]string{
			"field1": "value1",
			"field2": "value2",
			"field3": "value3",
			"field4": "value4",
			"field5": "value5",
		},
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
		Version:   1,
	}
	require.NoError(t, storage.UpsertVector(ctx, ns, vec))

	// Delete should clean up all metadata indexes
	err := storage.DeleteVector(ctx, ns, 1)
	assert.NoError(t, err)

	// Verify deletion
	_, err = storage.GetVector(ctx, ns, 1)
	assert.ErrorIs(t, err, ErrVectorNotFound)
	requireVectorGone(t, storage.db, ns, 1)
}

// TestBatchUpsertVectors_MixedOps tests batch upsert
func TestBatchUpsertVectors_MixedOps(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "batch_upsert_mixed"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Create batch of vectors
	vecs := make([]*VectorValue, 10)
	for i := 0; i < 10; i++ {
		vecs[i] = &VectorValue{
			ID:        uint64(i + 1),
			Embedding: make([]float32, 128),
			Metadata: map[string]string{
				"index": string(rune('0' + i)),
				"batch": "true",
			},
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
			Version:   1,
		}
	}

	// Batch upsert
	err := storage.BatchUpsertVectors(ctx, ns, vecs)
	assert.NoError(t, err)

	// Verify all vectors were inserted
	for i := 0; i < 10; i++ {
		retrieved, err := storage.GetVector(ctx, ns, uint64(i+1))
		assert.NoError(t, err)
		assert.NotNil(t, retrieved)
	}
}

// TestBatchDeleteVectors_MultipleVecs tests batch delete
func TestBatchDeleteVectors_MultipleVecs(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	ns := "batch_delete_multi"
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
			Metadata:  map[string]string{"index": string(rune('0' + i))},
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
			Version:   1,
		}
		require.NoError(t, storage.UpsertVector(ctx, ns, vec))
	}

	// Batch delete half
	ids := []uint64{1, 2, 3, 4, 5}
	err := storage.BatchDeleteVectors(ctx, ns, ids)
	assert.NoError(t, err)

	// Verify deletion
	for _, id := range ids {
		_, err := storage.GetVector(ctx, ns, id)
		assert.ErrorIs(t, err, ErrVectorNotFound)
	}

	// Verify remaining vectors
	for i := uint64(6); i <= 10; i++ {
		retrieved, err := storage.GetVector(ctx, ns, i)
		assert.NoError(t, err)
		assert.NotNil(t, retrieved)
	}
}

// TestUpsertVector_UpdateExistingVersions tests update with old vector decode failure
func TestUpsertVector_UpdateExistingVersions(t *testing.T) {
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

	// Insert vector v1
	vec := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata: map[string]string{
			"key1": "value1",
			"key2": "value2",
		},
		Version: 1,
	}
	err := storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Update to v2 with different metadata
	vec.Version = 2
	vec.Metadata = map[string]string{
		"key1": "new_value1",
		"key3": "value3",
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Verify v2 is retrieved
	retrieved, err := storage.GetVector(ctx, ns, 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), retrieved.Version)
	assert.Equal(t, "new_value1", retrieved.Metadata["key1"])
	assert.Equal(t, "value3", retrieved.Metadata["key3"])
	assert.NotContains(t, retrieved.Metadata, "key2")
}

// TestDeleteVector_WithMultipleVersionsAndMetadata tests deletion with multiple versions
func TestDeleteVector_WithMultipleVersionsAndMetadata(t *testing.T) {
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

	// Insert vector with v1
	vec := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Metadata: map[string]string{
			"category": "v1",
			"type":     "test",
		},
		Version: 1,
	}
	err := storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Update to v2
	vec.Version = 2
	vec.Metadata["category"] = "v2"
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Update to v3
	vec.Version = 3
	vec.Metadata["category"] = "v3"
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Delete all versions
	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	// Verify vector is gone
	_, err = storage.GetVector(ctx, ns, 1)
	assert.Equal(t, ErrVectorNotFound, err)
}

// TestUpsertVector_VersionUpdate tests updating a vector with version > 1
func TestUpsertVector_VersionUpdate(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "test_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Insert version 1
	vec1 := &VectorValue{
		ID:        1,
		Embedding: []float32{0.1, 0.2, 0.3},
		Metadata: map[string]string{
			"field1": "old_value",
			"field2": "value2",
		},
		Version: 1,
	}
	err = storage.UpsertVector(ctx, "test_ns", vec1)
	require.NoError(t, err)

	// Update to version 2 with different metadata
	vec2 := &VectorValue{
		ID:        1,
		Embedding: []float32{0.4, 0.5, 0.6},
		Metadata: map[string]string{
			"field1": "new_value", // Changed value
			"field3": "value3",    // New field
		},
		Version: 2,
	}
	err = storage.UpsertVector(ctx, "test_ns", vec2)
	assert.NoError(t, err)

	// Verify version 2 exists
	retrieved, err := storage.GetVector(ctx, "test_ns", 1)
	assert.NoError(t, err)
	assert.Equal(t, uint64(2), retrieved.Version)
	assert.Equal(t, "new_value", retrieved.Metadata["field1"])
}

// TestGetVector_IteratorError tests GetVector when iterator fails
func TestGetVector_IteratorError(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "test_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Close the storage to cause iterator errors
	_ = storage.Close()

	// Try to get vector - should fail
	vec, err := storage.GetVector(ctx, "test_ns", 1)
	assert.Error(t, err)
	assert.Nil(t, vec)
}

// TestDeleteVector_WithMetadata tests deletion of vector with multiple metadata fields
func TestDeleteVector_WithMetadata(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "test_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Insert vector with multiple metadata fields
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
	err = storage.UpsertVector(ctx, "test_ns", vec)
	require.NoError(t, err)

	// Delete it
	err = storage.DeleteVector(ctx, "test_ns", 1)
	assert.NoError(t, err)

	// Verify it's gone
	retrieved, err := storage.GetVector(ctx, "test_ns", 1)
	assert.Error(t, err)
	assert.Nil(t, retrieved)
}

// TestBatchUpsertVectors_ErrorPath tests batch upsert error handling
func TestBatchUpsertVectors_ErrorPath(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "test_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Create batch with mix of valid and nil vectors
	vecs := []*VectorValue{
		{
			ID:        1,
			Embedding: []float32{0.1, 0.2, 0.3},
			Metadata:  map[string]string{"id": "1"},
			Version:   1,
		},
		nil, // This should cause an error
	}

	err = storage.BatchUpsertVectors(ctx, "test_ns", vecs)
	assert.Error(t, err)
}

// vectorGetOps reads the get operations counter of TestGetVector_Metrics from
// the metrics registry.
func vectorGetOps(t *testing.T) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == "qrdb_test_vector_get_operations_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}
	require.Fail(t, "the get operations counter is not registered")
	return 0
}

// requireIndexedFields checks that the metadata index of ns holds exactly the
// given field=value entries, in key order.
func requireIndexedFields(t *testing.T, s *PebbleVectorStorage, ns string, want ...string) {
	t.Helper()
	prefix := metadataIndexPrefix(ns)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: schema.PrefixSuccessor(prefix)})
	require.NoError(t, err)
	defer func() { _ = iter.Close() }()
	var got []string
	for iter.First(); iter.Valid(); iter.Next() {
		_, field, value, _, _, err := schema.DecodeMetadataKey(iter.Key())
		require.NoError(t, err)
		got = append(got, field+"="+value)
	}
	require.NoError(t, iter.Error())
	require.Equal(t, want, got)
}
