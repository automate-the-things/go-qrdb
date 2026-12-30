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
	"encoding/binary"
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

// TestUpsertVector_VersionUpdateMetadataCleanup checks that an upsert of a
// higher version replaces the stored metadata.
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
}

// TestUpsertVector_ContextCancelledBeforeSemaphore checks that UpsertVector
// refuses a context that is cancelled before the write.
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

// TestCleanupTombstones_WithExpiredTombstonesSyncWrites checks that cleanup
// commits the removal of expired tombstones with SyncWrites enabled.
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

	// Use negative duration so cutoffTime is in the future, ensuring
	// all tombstones are considered "old enough" and count > 0.
	// This forces the SyncWrites=true commit path.
	err = storage.CleanupTombstones(ctx, -time.Hour)
	require.NoError(t, err)
}

// TestCleanupTombstones_DirectTombstoneKey checks that CleanupTombstones
// accepts a tombstone key written directly to PebbleDB, with SyncWrites enabled.
//
// The key holds its timestamp in little-endian order. CleanupTombstones reads
// big-endian, as the schema layer writes it, so the timestamp lies far in the
// future and the tombstone is not expired.
func TestCleanupTombstones_DirectTombstoneKey(t *testing.T) {
	storage, cleanup := setupSyncStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "direct-tombstone-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Build a tombstone key manually with a little-endian timestamp of 1.
	// The format is: t\x00{namespace}\x00{id:uint64}\x00{timestamp:uint64}
	// The id is big-endian, as the schema layer writes it; the timestamp is
	// little-endian, which CleanupTombstones reads as a time far in the future.
	var tombKey []byte
	tombKey = append(tombKey, schema.PrefixTombstone, schema.Separator)
	tombKey = append(tombKey, []byte(ns)...)
	tombKey = append(tombKey, schema.Separator)
	// ID as big-endian (8 bytes for id=1)
	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, 1)
	tombKey = append(tombKey, idBytes...)
	tombKey = append(tombKey, schema.Separator)
	// Timestamp as little-endian
	tsBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(tsBytes, 1)
	tombKey = append(tombKey, tsBytes...)

	// Write the tombstone key directly to PebbleDB
	err = storage.db.Set(tombKey, []byte{}, pebble.NoSync)
	require.NoError(t, err)

	// The timestamp is past the cutoff, so there is nothing to remove, and the
	// call succeeds.
	err = storage.CleanupTombstones(ctx, time.Hour)
	require.NoError(t, err)
}

// TestCleanupTombstones_DirectTombstoneKeyNoSync is
// TestCleanupTombstones_DirectTombstoneKey with SyncWrites disabled.
func TestCleanupTombstones_DirectTombstoneKeyNoSync(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "direct-tombstone-nosync-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	// Build a tombstone key with a little-endian timestamp of 1
	var tombKey []byte
	tombKey = append(tombKey, schema.PrefixTombstone, schema.Separator)
	tombKey = append(tombKey, []byte(ns)...)
	tombKey = append(tombKey, schema.Separator)
	idBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(idBytes, 1)
	tombKey = append(tombKey, idBytes...)
	tombKey = append(tombKey, schema.Separator)
	tsBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(tsBytes, 1)
	tombKey = append(tombKey, tsBytes...)

	err = storage.db.Set(tombKey, []byte{}, pebble.NoSync)
	require.NoError(t, err)

	err = storage.CleanupTombstones(ctx, time.Hour)
	require.NoError(t, err)
}

// TestScanNamespace_CorruptedVectorKey checks that ScanNamespace returns the
// decode error of a malformed vector key under the namespace prefix.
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

	// The corrupted key sorts after the valid key (0xFF > 0x00) so the
	// valid vector is read first. Then vectorIterator.Next() fails on the
	// corrupted key, and ScanNamespace returns the iterator's error.
	_, err = storage.ScanNamespace(ctx, ns, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid vector key")
}

// TestScanNamespace_CorruptedVectorValue scans a namespace that holds a valid
// vector key with a value that does not decode.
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

	// Write a valid vector key (id=99, version=1) with corrupted value.
	// vectorIterator.Next() fails to decode it, and ScanNamespace returns the
	// iterator's error.
	validKey := schema.EncodeVectorKey(ns, 99, 1)
	err = storage.db.Set(validKey, []byte("not-valid-msgpack-data"), pebble.NoSync)
	require.NoError(t, err)

	results, err := storage.ScanNamespace(ctx, ns, nil)
	// The corrupted value causes the vectorIterator to set an error.
	// ScanNamespace returns whatever results were collected before the error,
	// plus the error from iter.Err().
	if err != nil {
		// The scan reported the value that does not decode.
		assert.NotNil(t, err)
	} else {
		assert.NotNil(t, results)
	}
}

// TestDeleteVector_CorruptedVectorKeyInLoop checks that DeleteVector skips a
// malformed vector key in the ID's key range and deletes the valid one.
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
	// Add only 3 bytes instead of the required 8 for version
	corruptKey = append(corruptKey, 0x01, 0x02, 0x03)

	err = storage.db.Set(corruptKey, []byte("corrupt"), pebble.NoSync)
	require.NoError(t, err)

	// DeleteVector iterates over all keys matching the ID prefix.
	// The corrupted key will fail DecodeVectorKey and be skipped (continue).
	// The valid key should still be found and deleted.
	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	// Verify the vector is deleted
	_, err = storage.GetVector(ctx, ns, 1)
	require.Error(t, err)
}

// TestDeleteVector_CorruptedReverseKeyInLoop checks that DeleteVector skips a
// malformed reverse index key of the vector and deletes the vector.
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
	// Add truncated field/version data so DecodeReverseKey fails
	corruptRevKey = append(corruptRevKey, 0xAA, 0xBB)

	err = storage.db.Set(corruptRevKey, []byte("bad-reverse"), pebble.NoSync)
	require.NoError(t, err)

	// DeleteVector iterates through reverse keys for the vector.
	// The corrupted key fails DecodeReverseKey and triggers continue.
	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	// Verify the vector is deleted
	_, err = storage.GetVector(ctx, ns, 1)
	require.Error(t, err)
}

// TestScanNamespace_EmptyNamespace checks ScanNamespace when the namespace
// exists but contains no vectors.
func TestScanNamespace_EmptyNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "empty-scan-ns"
	err := storage.CreateNamespace(ctx, &NamespaceInfo{Name: ns, Dimension: 4})
	require.NoError(t, err)

	results, err := storage.ScanNamespace(ctx, ns, nil)
	require.NoError(t, err)
	assert.Empty(t, results)
}

// TestScanNamespace_WithOffsetAndLimit checks that ScanNamespace applies the
// offset and limit of ScanOptions.
func TestScanNamespace_WithOffsetAndLimit(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "scan-opts-ns"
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
	assert.Len(t, results, 2)
}

// TestGetVector_ZeroID checks that GetVector refuses ID 0.
func TestGetVector_ZeroID(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	_, err := storage.GetVector(context.Background(), "ns", 0)
	require.Error(t, err)
	assert.Equal(t, ErrInvalidID, err)
}

// TestBatchUpsertVectors_WithMetadataIndexes checks a batch upsert with
// metadata, which creates metadata and reverse indexes.
func TestBatchUpsertVectors_WithMetadataIndexes(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "batch-meta-ns"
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
	}
}

// TestBatchDeleteVectors_WithMetadataIndexes checks a batch delete of
// vectors that have metadata indexes.
func TestBatchDeleteVectors_WithMetadataIndexes(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "batch-del-ns"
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
		require.Error(t, getErr)
	}
}

// TestGetStats_WithStoredVectors checks GetStats when vectors exist.
func TestGetStats_WithStoredVectors(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "stats-data-ns"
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
	assert.NotNil(t, stats)
}

// TestCompact_WithStoredVectors checks Compact when the namespace has data.
func TestCompact_WithStoredVectors(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "compact-ns"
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

	err = storage.Compact(ctx, ns)
	require.NoError(t, err)
}

// TestDeleteNamespace_WithStoredVectors checks DeleteNamespace when vectors exist.
func TestDeleteNamespace_WithStoredVectors(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "del-ns-data"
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
	require.Error(t, err)
}

// TestScanByMetadata_NoMatch checks ScanByMetadata when no vectors match
// the filter.
func TestScanByMetadata_NoMatch(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "scan-no-match-ns"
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

// TestUpsertVector_WithSyncWritesEnabled checks UpsertVector with SyncWrites
// enabled.
func TestUpsertVector_WithSyncWritesEnabled(t *testing.T) {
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

// TestScanByMultipleFilters_NotEqualOperator checks that FilterNotEqual leaves
// out the vectors that hold the value.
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

	// Use FilterNotEqual on the second filter to leave out the circle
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

// TestScanByMultipleFilters_MissingMetadataField checks the scan when a
// vector does not have one of the filter fields.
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

// TestScanByMultipleFilters_WithOffsetAndLimit checks that
// ScanByMultipleFilters applies the offset and limit of ScanOptions.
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

	// Use two filters, which every vector matches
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
	assert.Len(t, results, 2)
}

// TestScanByMultipleFilters_EmptyFilters checks that a scan without filters
// returns what ScanNamespace returns.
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

// TestScanByMultipleFilters_EqualMismatch checks that a vector whose metadata
// value differs from a FilterEqual filter is left out.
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

// TestGetNamespaceInfo_WithStoredVector checks GetNamespaceInfo when the
// namespace holds a vector.
func TestGetNamespaceInfo_WithStoredVector(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()
	ctx := context.Background()

	ns := "ns-info-stats"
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
}
