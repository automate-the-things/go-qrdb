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
	"os"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
)

// setupSyncStorage creates a PebbleVectorStorage with SyncWrites enabled.
func setupSyncStorage(t *testing.T) (*PebbleVectorStorage, func()) {
	t.Helper()
	tmpDir := t.TempDir()
	require.NoError(t, os.MkdirAll(tmpDir, 0o750))

	config := DefaultConfig(tmpDir)
	config.SyncWrites = true

	log := &testLogger{}
	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)

	cleanup := func() {
		_ = storage.Close()
		_ = os.RemoveAll(tmpDir)
	}
	return storage, cleanup
}

// TestUpsertVector_VersionUpdateMetadataCleanup covers the update path in
// UpsertVector where Version > 1 triggers old metadata index cleanup.
func TestUpsertVector_VersionUpdateMetadataCleanup(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "version-cleanup-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert version 1
	vec1 := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"color": "red", "size": "large"},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec1)
	require.NoError(t, err)

	// Update to version 2 with different metadata
	vec2 := &VectorValue{
		ID:        1,
		Embedding: []float32{5.0, 6.0, 7.0, 8.0},
		Metadata:  map[string]string{"color": "blue"},
		Version:   2,
	}
	err = storage.UpsertVector(ctx, ns, vec2)
	require.NoError(t, err)

	// Retrieve should return latest version
	result, err := storage.GetVector(ctx, ns, 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), result.Version)
	assert.Equal(t, "blue", result.Metadata["color"])

	// The index no longer finds the vector under the replaced value.
	stale, err := storage.ScanByMetadata(ctx, ns, "color", "red", nil)
	require.NoError(t, err)
	assert.Empty(t, stale)
}

// TestUpsertVector_ContextCancelledBeforeSemaphore covers the context
// cancellation path in UpsertVector when context is cancelled before write.
func TestUpsertVector_ContextCancelledBeforeSemaphore(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err := storage.UpsertVector(ctx, "test-ns", vec)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrContextCanceled)
}

// TestCleanupTombstones_WithExpiredTombstonesSyncWrites checks that a store
// with SyncWrites removes the expired tombstone a delete left.
func TestCleanupTombstones_WithExpiredTombstonesSyncWrites(t *testing.T) {
	storage, cleanup := setupSyncStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "sync-tombstone-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert then delete a vector to create tombstones
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	require.Equal(t, 1, countPrefix(t, storage.db, schema.EncodeTombstonePrefix(ns)))

	// A negative retention puts the cutoff in the future, so the tombstone
	// is expired.
	err = storage.CleanupTombstones(ctx, -time.Hour)
	require.NoError(t, err)
	assert.Zero(t, countPrefix(t, storage.db, schema.EncodeTombstonePrefix(ns)))
}

// TestCleanupTombstones_DirectTombstoneKey checks that a tombstone key written
// directly to the database, with a timestamp long past the retention, is
// removed by a store with SyncWrites.
func TestCleanupTombstones_DirectTombstoneKey(t *testing.T) {
	storage, cleanup := setupSyncStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "direct-tombstone-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// The timestamp is one second after the epoch.
	err = storage.db.Set(schema.EncodeTombstoneKey(ns, 1, 1), []byte{}, pebble.NoSync)
	require.NoError(t, err)

	err = storage.CleanupTombstones(ctx, time.Hour)
	require.NoError(t, err)
	assert.Zero(t, countPrefix(t, storage.db, schema.EncodeTombstonePrefix(ns)))
}

// TestCleanupTombstones_DirectTombstoneKeyNoSync checks the same removal in a
// store without SyncWrites.
func TestCleanupTombstones_DirectTombstoneKeyNoSync(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "direct-tombstone-nosync-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// The timestamp is one second after the epoch.
	err = storage.db.Set(schema.EncodeTombstoneKey(ns, 1, 1), []byte{}, pebble.NoSync)
	require.NoError(t, err)

	err = storage.CleanupTombstones(ctx, time.Hour)
	require.NoError(t, err)
	assert.Zero(t, countPrefix(t, storage.db, schema.EncodeTombstonePrefix(ns)))
}

// TestScanNamespace_CorruptedVectorKey checks that a malformed vector key under
// the namespace prefix makes the scan return the decode error.
func TestScanNamespace_CorruptedVectorKey(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "corrupt-key-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert a valid vector first
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Write a malformed vector key directly to PebbleDB.
	// Format should be: v\x00{namespace}\x00{id:8bytes}\x00{version:8bytes}
	// We write a key that matches the prefix but is too short to contain
	// the full ID and version bytes, causing DecodeVectorKey to fail.
	corruptKey := []byte{schema.PrefixVector, schema.Separator}
	corruptKey = append(corruptKey, []byte(ns)...)
	corruptKey = append(corruptKey, schema.Separator)
	corruptKey = append(corruptKey, 0xFF, 0xFF) // Too short for a valid uint64 ID

	err = storage.db.Set(corruptKey, []byte("garbage"), pebble.NoSync)
	require.NoError(t, err)

	// The malformed key sorts after the valid one, so the scan reads the valid
	// vector first and then fails.
	_, err = storage.ScanNamespace(ctx, ns, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid vector key")
}

// TestScanNamespace_CorruptedVectorValue checks that a record that does not
// decode makes the scan return the decode error and no vectors.
func TestScanNamespace_CorruptedVectorValue(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "corrupt-val-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert a valid vector
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Write a valid vector key (id=99, version=1) with a corrupted value.
	validKey := schema.EncodeVectorKey(ns, 99, 1)
	err = storage.db.Set(validKey, []byte("not-valid-msgpack-data"), pebble.NoSync)
	require.NoError(t, err)

	results, err := storage.ScanNamespace(ctx, ns, nil)
	_, decodeErr := schema.DecodeVectorValue([]byte("not-valid-msgpack-data"))
	require.Error(t, decodeErr)
	require.EqualError(t, err, decodeErr.Error())
	assert.Nil(t, results)
}

// TestDeleteVector_CorruptedVectorKeyInLoop checks that a malformed key in the
// range of the vector's ID does not stop the delete: the valid record and its
// index entries are removed.
func TestDeleteVector_CorruptedVectorKeyInLoop(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "corrupt-del-key-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert a valid vector with ID=1
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"k": "v"},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Write a corrupted key that falls within the ID=1 vector key prefix range.
	// The prefix for ID=1 is: v\x00{ns}\x00{id:8bytes}\x00
	// We add a key that starts with this prefix but has truncated version bytes.
	prefix := schema.EncodeVectorKeyPrefix(ns, 1)
	corruptKey := make([]byte, len(prefix))
	copy(corruptKey, prefix)
	// Add only 3 bytes instead of the required 8 for version, sorting before
	// the valid key so the loop meets it first
	corruptKey = append(corruptKey, 0x00, 0x00, 0x00)

	err = storage.db.Set(corruptKey, []byte("corrupt"), pebble.NoSync)
	require.NoError(t, err)

	// DeleteVector iterates over all keys matching the ID prefix.
	// The corrupted key will fail DecodeVectorKey and be skipped (continue).
	// The valid key should still be found and deleted.
	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	// Only the malformed key is left.
	_, _, err = storage.db.Get(schema.EncodeVectorKey(ns, 1, 1))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	assert.Equal(t, 1, countPrefix(t, storage.db, prefix))
	assert.Zero(t, countPrefix(t, storage.db, metadataIndexPrefix(ns)))
	assert.Zero(t, countPrefix(t, storage.db, schema.EncodeReverseKeyPrefix(ns, 1)))
}

// TestDeleteVector_CorruptedReverseKeyInLoop checks that a malformed reverse
// index key does not stop the delete: the record and its valid index entries
// are removed.
func TestDeleteVector_CorruptedReverseKeyInLoop(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "corrupt-rev-key-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert a valid vector with metadata (creates reverse index entries)
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"color": "red"},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Write a corrupted reverse key that falls within the ID=1 reverse prefix.
	// Reverse key prefix: r\x00{ns}\x00{id:8bytes}\x00
	reversePrefix := schema.EncodeReverseKeyPrefix(ns, 1)
	corruptRevKey := make([]byte, len(reversePrefix))
	copy(corruptRevKey, reversePrefix)
	// Add truncated field/version data so DecodeReverseKey fails, sorting
	// before the valid key so the loop meets it first
	corruptRevKey = append(corruptRevKey, 0x01, 0x02)

	err = storage.db.Set(corruptRevKey, []byte("bad-reverse"), pebble.NoSync)
	require.NoError(t, err)

	// DeleteVector iterates through reverse keys for the vector.
	// The corrupted key fails DecodeReverseKey and triggers continue.
	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	// Verify the vector is deleted
	_, err = storage.GetVector(ctx, ns, 1)
	require.ErrorIs(t, err, ErrVectorNotFound)

	// Only the malformed reverse key is left.
	assert.Zero(t, countPrefix(t, storage.db, metadataIndexPrefix(ns)))
	assert.Equal(t, 1, countPrefix(t, storage.db, reversePrefix))
}

// TestScanNamespace_EmptyNamespaceFinal covers ScanNamespace when the
// namespace exists but contains no vectors.
func TestScanNamespace_EmptyNamespaceFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "empty-scan-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	results, err := storage.ScanNamespace(ctx, ns, nil)
	require.NoError(t, err)
	assert.Empty(t, results)
}

// TestScanNamespace_WithOffsetAndLimitFinal checks that a scan skips Offset
// vectors and returns the next Limit of them.
func TestScanNamespace_WithOffsetAndLimitFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "scan-opts-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert 5 vectors
	for i := uint64(1); i <= 5; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: []float32{float32(i), 2.0, 3.0, 4.0},
			Version:   1,
		}
		upsertErr := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, upsertErr)
	}

	// Scan with offset and limit
	results, err := storage.ScanNamespace(ctx, ns, &ScanOptions{
		Offset: 1,
		Limit:  2,
	})
	require.NoError(t, err)
	assert.Equal(t, []uint64{2, 3}, scanOrderIDs(results))
}

// TestGetVector_InvalidIDZeroFinal covers GetVector when called with ID=0.
func TestGetVector_InvalidIDZeroFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	_, err := storage.GetVector(context.Background(), "ns", 0)
	require.Error(t, err)
	assert.Equal(t, ErrInvalidID, err)
}

// TestBatchUpsertVectors_WithMetadataIndexesFinal covers batch upsert with
// metadata that creates metadata and reverse indexes.
func TestBatchUpsertVectors_WithMetadataIndexesFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "batch-meta-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vectors := []*VectorValue{
		{
			ID:        1,
			Embedding: []float32{1.0, 2.0, 3.0, 4.0},
			Metadata:  map[string]string{"type": "a", "group": "1"},
			Version:   1,
		},
		{
			ID:        2,
			Embedding: []float32{5.0, 6.0, 7.0, 8.0},
			Metadata:  map[string]string{"type": "b", "group": "2"},
			Version:   1,
		},
	}

	err = storage.BatchUpsertVectors(ctx, ns, vectors)
	require.NoError(t, err)

	// Verify vectors can be retrieved
	for _, v := range vectors {
		result, getErr := storage.GetVector(ctx, ns, v.ID)
		require.NoError(t, getErr)
		assert.Equal(t, v.Metadata, result.Metadata)
		assert.Equal(t, 2, countPrefix(t, storage.db, schema.EncodeReverseKeyPrefix(ns, v.ID)))
	}

	// The metadata index finds the vector by its value.
	indexed, err := storage.ScanByMetadata(ctx, ns, "type", "b", nil)
	require.NoError(t, err)
	assert.Equal(t, []uint64{2}, scanOrderIDs(indexed))
}

// TestBatchDeleteVectors_WithExistingDataFinal covers batch delete of
// vectors that have metadata indexes.
func TestBatchDeleteVectors_WithExistingDataFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "batch-del-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert vectors
	for i := uint64(1); i <= 3; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: []float32{float32(i), 2.0, 3.0, 4.0},
			Metadata:  map[string]string{"idx": "val"},
			Version:   1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Batch delete
	err = storage.BatchDeleteVectors(ctx, ns, []uint64{1, 2, 3})
	require.NoError(t, err)

	// Verify all deleted
	for i := uint64(1); i <= 3; i++ {
		_, getErr := storage.GetVector(ctx, ns, i)
		require.ErrorIs(t, getErr, ErrVectorNotFound)
		requireVectorGone(t, storage.db, ns, i)
	}
}

// TestGetStats_WithDataFinal covers GetStats when vectors exist.
func TestGetStats_WithDataFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "stats-data-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	stats, err := storage.GetStats(ctx, ns)
	require.NoError(t, err)
	assert.Equal(t, ns, stats.Namespace)
	assert.Equal(t, uint64(1), stats.Count)
	assert.NotZero(t, stats.SizeBytes)
}

// TestCompact_WithExistingDataFinal covers Compact when the namespace has data.
func TestCompact_WithExistingDataFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "compact-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	for i := uint64(1); i <= 5; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: []float32{float32(i), 2.0, 3.0, 4.0},
			Version:   1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	requireCompacts(t, storage, ns)
}

// TestDeleteNamespace_WithDataFinal covers DeleteNamespace when vectors exist.
func TestDeleteNamespace_WithDataFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "del-ns-data-final"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	err = storage.DeleteNamespace(ctx, ns)
	require.NoError(t, err)

	// Verify namespace is gone
	_, err = storage.GetNamespaceInfo(ctx, ns)
	require.ErrorIs(t, err, ErrNamespaceNotFound)
	assert.Zero(t, countPrefix(t, storage.db, schema.EncodeNamespacePrefix(ns)))
}

// TestScanByMetadata_NoMatchFinal covers ScanByMetadata when no
// vectors match the filter.
func TestScanByMetadata_NoMatchFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "scan-no-match-final-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"color": "red"},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// Search for non-matching value
	results, err := storage.ScanByMetadata(ctx, ns, "color", "blue", nil)
	require.NoError(t, err)
	assert.Empty(t, results)
}

// TestUpsertVector_WithSyncWritesFinal covers UpsertVector with SyncWrites enabled.
func TestUpsertVector_WithSyncWritesFinal(t *testing.T) {
	storage, cleanup := setupSyncStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "sync-upsert-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"key": "val"},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	result, err := storage.GetVector(ctx, ns, 1)
	require.NoError(t, err)
	assert.Equal(t, "val", result.Metadata["key"])
}

// TestScanByMultipleFilters_NotEqualOperator checks that FilterNotEqual drops
// the vectors that hold the filter's value.
func TestScanByMultipleFilters_NotEqualOperator(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "multi-filter-ne-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert vectors with different metadata
	vectors := []*VectorValue{
		{
			ID:        1,
			Embedding: []float32{1.0, 2.0, 3.0, 4.0},
			Metadata:  map[string]string{"color": "red", "shape": "circle"},
			Version:   1,
		},
		{
			ID:        2,
			Embedding: []float32{5.0, 6.0, 7.0, 8.0},
			Metadata:  map[string]string{"color": "red", "shape": "square"},
			Version:   1,
		},
		{
			ID:        3,
			Embedding: []float32{9.0, 10.0, 11.0, 12.0},
			Metadata:  map[string]string{"color": "blue", "shape": "circle"},
			Version:   1,
		},
	}
	for _, v := range vectors {
		err = storage.UpsertVector(ctx, ns, v)
		require.NoError(t, err)
	}

	// Use FilterNotEqual on the second filter to cover the NotEqual branch
	filters := []MetadataFilter{
		{Field: "color", Value: "red", Operator: FilterEqual},
		{Field: "shape", Value: "circle", Operator: FilterNotEqual},
	}

	results, err := storage.ScanByMultipleFilters(ctx, ns, filters, nil)
	require.NoError(t, err)
	// Only vector 2 (red, square) should match: color=red AND shape!=circle
	assert.Len(t, results, 1)
	if len(results) > 0 {
		assert.Equal(t, uint64(2), results[0].ID)
	}
}

// TestScanByMultipleFilters_MissingMetadataField checks that a vector without
// one of the filtered fields does not match.
func TestScanByMultipleFilters_MissingMetadataField(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "multi-filter-missing-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert vectors: one has "tier" metadata, others don't
	vectors := []*VectorValue{
		{
			ID:        1,
			Embedding: []float32{1.0, 2.0, 3.0, 4.0},
			Metadata:  map[string]string{"color": "red"},
			Version:   1,
		},
		{
			ID:        2,
			Embedding: []float32{5.0, 6.0, 7.0, 8.0},
			Metadata:  map[string]string{"color": "red", "tier": "premium"},
			Version:   1,
		},
	}
	for _, v := range vectors {
		err = storage.UpsertVector(ctx, ns, v)
		require.NoError(t, err)
	}

	// Filter by color=red AND tier=premium - vector 1 is missing "tier"
	filters := []MetadataFilter{
		{Field: "color", Value: "red", Operator: FilterEqual},
		{Field: "tier", Value: "premium", Operator: FilterEqual},
	}

	results, err := storage.ScanByMultipleFilters(ctx, ns, filters, nil)
	require.NoError(t, err)
	assert.Len(t, results, 1)
	if len(results) > 0 {
		assert.Equal(t, uint64(2), results[0].ID)
	}
}

// TestScanByMultipleFilters_WithOffsetAndLimit checks that Offset and Limit
// apply to the vectors that match every filter.
func TestScanByMultipleFilters_WithOffsetAndLimit(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "multi-filter-paging-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Insert 5 vectors all matching the first filter
	for i := uint64(1); i <= 5; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: []float32{float32(i), 2.0, 3.0, 4.0},
			Metadata:  map[string]string{"color": "red", "group": "a"},
			Version:   1,
		}
		err = storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Use two filters so we exercise the multi-filter path
	filters := []MetadataFilter{
		{Field: "color", Value: "red", Operator: FilterEqual},
		{Field: "group", Value: "a", Operator: FilterEqual},
	}

	// Apply offset and limit
	results, err := storage.ScanByMultipleFilters(ctx, ns, filters, &ScanOptions{
		Offset: 1,
		Limit:  2,
	})
	require.NoError(t, err)
	assert.Equal(t, []uint64{2, 3}, scanOrderIDs(results))
}

// TestScanByMultipleFilters_EmptyFilters checks that a scan without filters
// returns every vector of the namespace.
func TestScanByMultipleFilters_EmptyFilters(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "multi-filter-empty-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	results, err := storage.ScanByMultipleFilters(ctx, ns, nil, nil)
	require.NoError(t, err)
	assert.Len(t, results, 1)
}

// TestScanByMultipleFilters_EqualMismatch checks that a vector with another value
// in a filtered field does not match.
func TestScanByMultipleFilters_EqualMismatch(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "multi-filter-mismatch-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Metadata:  map[string]string{"color": "red", "size": "large"},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	// First filter matches, second filter does not
	filters := []MetadataFilter{
		{Field: "color", Value: "red", Operator: FilterEqual},
		{Field: "size", Value: "small", Operator: FilterEqual},
	}

	results, err := storage.ScanByMultipleFilters(ctx, ns, filters, nil)
	require.NoError(t, err)
	assert.Empty(t, results)
}

// TestGetNamespaceInfo_WithStatsFinal checks that the namespace info carries the
// vector count and the stored bytes along with the namespace's own fields.
func TestGetNamespaceInfo_WithStatsFinal(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "ns-info-stats-final"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{
		Name:      ns,
		Dimension: 4,
		Metadata:  map[string]string{"env": "test"},
	})
	require.NoError(t, err)

	// Insert a vector so stats.Count > 0
	vec := &VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0, 4.0},
		Version:   1,
	}
	err = storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	info, err := storage.GetNamespaceInfo(ctx, ns)
	require.NoError(t, err)
	assert.Equal(t, ns, info.Name)
	assert.Equal(t, uint32(4), info.Dimension)
	assert.Equal(t, uint64(1), info.VectorCount)
	assert.NotZero(t, info.StorageBytes)
	assert.Equal(t, map[string]string{"env": "test"}, info.Metadata)
}
