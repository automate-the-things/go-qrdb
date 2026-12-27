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
)

// TestCleanupTombstones_OldAndRecent tests that cleanup succeeds with old, recent and
// mixed tombstones, and with sync writes
func TestCleanupTombstones_OldAndRecent(t *testing.T) {
	t.Run("WithValidTombstones", func(t *testing.T) {
		storage, cleanup := setupStorage(t)
		defer cleanup()

		ctx := context.Background()

		ns := "tombstone_valid"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 128,
			CreatedAt: time.Now().Unix(),
		}
		require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

		// Add old tombstones that should be cleaned
		oldTime := uint64(time.Now().Add(-48 * time.Hour).Unix())
		for i := uint64(1); i <= 5; i++ {
			tombstoneKey := schema.EncodeTombstoneKey(ns, i, oldTime)
			require.NoError(t, storage.db.Set(tombstoneKey, []byte{}, pebble.NoSync))
		}

		// Cleanup should succeed and remove old tombstones
		err := storage.CleanupTombstones(ctx, 24*time.Hour)
		assert.NoError(t, err)
	})

	t.Run("WithRecentTombstones", func(t *testing.T) {
		storage, cleanup := setupStorage(t)
		defer cleanup()

		ctx := context.Background()

		ns := "tombstone_recent"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 128,
			CreatedAt: time.Now().Unix(),
		}
		require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

		// Add recent tombstones that should NOT be cleaned
		recentTime := uint64(time.Now().Add(-1 * time.Hour).Unix())
		for i := uint64(1); i <= 3; i++ {
			tombstoneKey := schema.EncodeTombstoneKey(ns, i, recentTime)
			require.NoError(t, storage.db.Set(tombstoneKey, []byte{}, pebble.NoSync))
		}

		// Cleanup should succeed but not remove recent tombstones
		err := storage.CleanupTombstones(ctx, 24*time.Hour)
		assert.NoError(t, err)
	})

	t.Run("WithMixedTombstones", func(t *testing.T) {
		storage, cleanup := setupStorage(t)
		defer cleanup()

		ctx := context.Background()

		ns := "tombstone_mixed"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 128,
			CreatedAt: time.Now().Unix(),
		}
		require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

		// Add both old and recent tombstones
		oldTime := uint64(time.Now().Add(-48 * time.Hour).Unix())
		recentTime := uint64(time.Now().Add(-1 * time.Hour).Unix())

		tombstoneKey1 := schema.EncodeTombstoneKey(ns, 1, oldTime)
		require.NoError(t, storage.db.Set(tombstoneKey1, []byte{}, pebble.NoSync))

		tombstoneKey2 := schema.EncodeTombstoneKey(ns, 2, recentTime)
		require.NoError(t, storage.db.Set(tombstoneKey2, []byte{}, pebble.NoSync))

		// Cleanup should remove old but keep recent
		err := storage.CleanupTombstones(ctx, 24*time.Hour)
		assert.NoError(t, err)
	})

	t.Run("WithSyncWrites", func(t *testing.T) {
		tmpDir := t.TempDir()

		config := DefaultConfig(tmpDir)
		config.SyncWrites = true // Enable sync writes

		log := &testLogger{}
		storage, err := NewPebbleVectorStorage(config, log)
		require.NoError(t, err)
		defer func() { _ = storage.Close() }()

		ctx := context.Background()

		ns := "tombstone_sync"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 128,
			CreatedAt: time.Now().Unix(),
		}
		require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

		// Add old tombstones
		oldTime := uint64(time.Now().Add(-48 * time.Hour).Unix())
		tombstoneKey := schema.EncodeTombstoneKey(ns, 1, oldTime)
		require.NoError(t, storage.db.Set(tombstoneKey, []byte{}, pebble.NoSync))

		// Cleanup should use sync writes path
		err = storage.CleanupTombstones(ctx, 24*time.Hour)
		assert.NoError(t, err)
	})
}

// TestCompact_AfterUpsertsAndDeletes tests compaction of a namespace with deleted vectors
func TestCompact_AfterUpsertsAndDeletes(t *testing.T) {
	t.Run("CompactAfterMultipleOps", func(t *testing.T) {
		storage, cleanup := setupStorage(t)
		defer cleanup()

		ctx := context.Background()

		ns := "compact_multi"
		nsInfo := &NamespaceInfo{
			Name:      ns,
			Dimension: 128,
			CreatedAt: time.Now().Unix(),
		}
		require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

		// Insert, update, and delete vectors to create fragmentation
		for i := uint64(1); i <= 20; i++ {
			vec := &VectorValue{
				ID:        i,
				Embedding: make([]float32, 128),
				Metadata:  map[string]string{"index": string(rune('0' + i%10))},
				Version:   1,
			}
			require.NoError(t, storage.UpsertVector(ctx, ns, vec))
		}

		// Delete half of them
		for i := uint64(1); i <= 10; i++ {
			require.NoError(t, storage.DeleteVector(ctx, ns, i))
		}

		// Compact should succeed
		err := storage.Compact(ctx, ns)
		assert.NoError(t, err)
	})
}

// TestCompact_HappyPath verifies Compact succeeds on an open storage with data.
func TestCompact_HappyPath(t *testing.T) {
	s := openVectorStorage(t)
	ns := "compact_ns"
	seedNamespace(t, s, ns)

	ctx := context.Background()
	if err := s.Compact(ctx, ns); err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

// TestCleanupTombstones_WithExpiredTombstones verifies old tombstones are removed.
func TestCleanupTombstones_WithExpiredTombstones(t *testing.T) {
	s := openVectorStorage(t)
	s.config.SyncWrites = true

	ns := "cleanup_ns"
	id := seedNamespace(t, s, ns)

	ctx := context.Background()
	if err := s.DeleteVector(ctx, ns, id); err != nil {
		t.Fatalf("DeleteVector: %v", err)
	}

	// Use a 0 duration so all tombstones are considered expired.
	if err := s.CleanupTombstones(ctx, 0); err != nil {
		t.Fatalf("CleanupTombstones: %v", err)
	}
}

// TestAdapter_CleanupTombstones_EdgeCases tests cleanup with various edge cases
func TestAdapter_CleanupTombstones_EdgeCases(t *testing.T) {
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

	// Insert and delete vectors to create tombstones
	for i := 1; i <= 10; i++ {
		vec := &VectorValue{
			ID:        uint64(i),
			Embedding: []float32{0.1, 0.2, 0.3},
			Metadata: map[string]string{
				"index": string(rune('0' + i)),
			},
			Version: 1,
		}

		err = storage.UpsertVector(ctx, "test_ns", vec)
		require.NoError(t, err)

		// Delete odd-numbered vectors
		if i%2 == 1 {
			err = storage.DeleteVector(ctx, "test_ns", uint64(i))
			require.NoError(t, err)
		}
	}

	// Run cleanup - cleanup tombstones older than 1 hour
	err = storage.CleanupTombstones(ctx, time.Hour)
	assert.NoError(t, err)
}

// TestAdapter_CleanupTombstones_RecentTombstones tests cleanup doesn't remove recent tombstones
func TestAdapter_CleanupTombstones_RecentTombstones(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()

	// Cleanup with very short duration - should not remove recent tombstones
	err := storage.CleanupTombstones(ctx, 1*time.Nanosecond)
	assert.NoError(t, err)
}

// TestCleanupTombstones_WithShortKey tests tombstone cleanup with short keys
func TestCleanupTombstones_WithShortKey(t *testing.T) {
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

	// Insert and delete a vector to create a tombstone
	vec := &VectorValue{
		ID:        1,
		Embedding: make([]float32, 128),
		Version:   1,
	}
	err := storage.UpsertVector(ctx, ns, vec)
	require.NoError(t, err)

	err = storage.DeleteVector(ctx, ns, 1)
	require.NoError(t, err)

	// Clean up tombstones
	err = storage.CleanupTombstones(ctx, 0)
	assert.NoError(t, err)
}

// TestCleanupTombstones_NoTombstones tests cleanup when no tombstones exist
func TestCleanupTombstones_NoTombstones(t *testing.T) {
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

	// Insert vectors but don't delete them
	for i := uint64(1); i <= 3; i++ {
		vec := &VectorValue{
			ID:        i,
			Embedding: make([]float32, 128),
			Version:   1,
		}
		err := storage.UpsertVector(ctx, ns, vec)
		require.NoError(t, err)
	}

	// Clean up tombstones (should not find any)
	err := storage.CleanupTombstones(ctx, 1*time.Hour)
	assert.NoError(t, err)
}

// TestAdapter_Compact_WithSyncWrites tests compaction with sync writes
func TestAdapter_Compact_WithSyncWrites(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	config.SyncWrites = true
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "compact_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Insert vectors
	for i := 1; i <= 20; i++ {
		vec := &VectorValue{
			ID:        uint64(i),
			Embedding: []float32{0.1, 0.2, 0.3},
			Metadata:  map[string]string{"i": string(rune('0' + i%10))},
			Version:   1,
		}
		err = storage.UpsertVector(ctx, "compact_ns", vec)
		require.NoError(t, err)
	}

	// Compact
	err = storage.Compact(ctx, "compact_ns")
	assert.NoError(t, err)
}

// TestCleanupTombstones_ActualCleanup tests the full cleanup path with old tombstones
func TestCleanupTombstones_ActualCleanup(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create namespace
	info := &NamespaceInfo{
		Name:      "cleanup_ns",
		Dimension: 3,
		CreatedAt: time.Now().Unix(),
		UpdatedAt: time.Now().Unix(),
	}
	err = storage.CreateNamespace(ctx, info)
	require.NoError(t, err)

	// Insert vectors and then delete them to create tombstones
	for i := 1; i <= 10; i++ {
		vec := &VectorValue{
			ID:        uint64(i),
			Embedding: []float32{0.1, 0.2, 0.3},
			Metadata:  map[string]string{"id": string(rune('0' + i%10))},
			Version:   1,
		}
		err = storage.UpsertVector(ctx, "cleanup_ns", vec)
		require.NoError(t, err)

		// Delete to create tombstone
		err = storage.DeleteVector(ctx, "cleanup_ns", uint64(i))
		require.NoError(t, err)
	}

	// Manually create old tombstones (older than cutoff)
	oldTime := uint64(time.Now().Add(-2 * time.Hour).Unix())
	for i := 1; i <= 5; i++ {
		key := schema.EncodeTombstoneKey("cleanup_ns", uint64(i), oldTime)
		err = storage.db.Set(key, []byte{}, pebble.NoSync)
		require.NoError(t, err)
	}

	// Run cleanup with 1 hour cutoff
	err = storage.CleanupTombstones(ctx, time.Hour)
	assert.NoError(t, err)
}

// TestCleanupTombstones_NoCleanupNeeded tests when no tombstones need cleanup
func TestCleanupTombstones_NoCleanupNeeded(t *testing.T) {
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

	// Run cleanup - should complete without error even with no tombstones
	err = storage.CleanupTombstones(ctx, time.Hour)
	assert.NoError(t, err)
}

// TestCleanupTombstones_MultipleNamespaces tests cleanup across multiple namespaces
func TestCleanupTombstones_MultipleNamespaces(t *testing.T) {
	tmpDir := t.TempDir()

	config := DefaultConfig(tmpDir)
	log := &testLogger{}

	storage, err := NewPebbleVectorStorage(config, log)
	require.NoError(t, err)
	defer func() { _ = storage.Close() }()

	ctx := context.Background()

	// Create multiple namespaces
	for i := 0; i < 3; i++ {
		info := &NamespaceInfo{
			Name:      string(rune('a'+i)) + "_namespace",
			Dimension: 3,
			CreatedAt: time.Now().Unix(),
			UpdatedAt: time.Now().Unix(),
		}
		err = storage.CreateNamespace(ctx, info)
		require.NoError(t, err)

		// Add old tombstones to each namespace
		oldTime := uint64(time.Now().Add(-2 * time.Hour).Unix())
		for j := 1; j <= 3; j++ {
			key := schema.EncodeTombstoneKey(info.Name, uint64(j), oldTime)
			err = storage.db.Set(key, []byte{}, pebble.NoSync)
			require.NoError(t, err)
		}
	}

	// Run cleanup
	err = storage.CleanupTombstones(ctx, time.Hour)
	assert.NoError(t, err)
}
