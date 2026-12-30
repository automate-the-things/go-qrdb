//go:build qrdb_vector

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

package hnsw

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPersistence_MetadataAndConnections checks that Save and Load keep metadata
// and connections, and that Load of an empty database keeps the defaults.
func TestPersistence_MetadataAndConnections(t *testing.T) {
	t.Run("Save with several nodes", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(tmpDir) }()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert multiple nodes
		for i := uint64(1); i <= 5; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Save should succeed
		err = idx.Save(db)
		require.NoError(t, err)
	})

	t.Run("Load with all metadata fields present", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(tmpDir) }()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Create and save index
		idx1, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		for i := uint64(1); i <= 10; i++ {
			vector := []float32{float32(i), float32(i * 2), float32(i * 3)}
			err = idx1.Insert(i, vector)
			require.NoError(t, err)
		}

		err = idx1.Save(db)
		require.NoError(t, err)

		// Load into new index
		idx2, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx2.Load(db)
		require.NoError(t, err)

		// All metadata should be loaded
		assert.Equal(t, idx1.entryPoint.Load(), idx2.entryPoint.Load())
		assert.Equal(t, idx1.maxLayer.Load(), idx2.maxLayer.Load())
		assert.Equal(t, idx1.dimensions.Load(), idx2.dimensions.Load())
		assert.Equal(t, idx1.Count(), idx2.Count())
	})

	t.Run("loadMetadata with missing metadata keys", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(tmpDir) }()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Don't save anything, just try to load
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Load should handle missing keys gracefully (pebble.ErrNotFound)
		err = idx.Load(db)
		require.NoError(t, err)

		// Values should remain at defaults
		assert.Equal(t, uint64(0), idx.entryPoint.Load())
		assert.Equal(t, int32(-1), idx.maxLayer.Load())
		assert.Equal(t, int32(0), idx.dimensions.Load())
	})

	t.Run("Save and Load keep node connections", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(tmpDir) }()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert node with connections at multiple layers
		for i := uint64(1); i <= 20; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Save should serialize all nodes with their connections
		err = idx.Save(db)
		require.NoError(t, err)

		// Verify by loading
		idx2, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx2.Load(db)
		require.NoError(t, err)

		// Check that connections were preserved
		for i := uint64(1); i <= 20; i++ {
			node1, err := idx.Get(i)
			if err != nil {
				continue
			}
			node2, err := idx2.Get(i)
			require.NoError(t, err)

			// Verify connections match for layer 0
			conns1 := node1.GetConnections(0)
			conns2 := node2.GetConnections(0)
			assert.Equal(t, len(conns1), len(conns2))
		}
	})
}

// TestLoadIteratorError tests error handling in Load iterator
func TestLoadIteratorError(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tmpDir) }()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)

	// Save valid data
	idx1, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	for i := uint64(1); i <= 5; i++ {
		err = idx1.Insert(i, []float32{float32(i), float32(i * 2)})
		require.NoError(t, err)
	}

	err = idx1.Save(db)
	require.NoError(t, err)

	// Add corrupt data after valid data
	key := []byte(prefixNode + "99999999999999999999")
	corruptData := []byte{0xFF, 0xFF, 0xFF}
	err = db.Set(key, corruptData, pebble.Sync)
	require.NoError(t, err)

	_ = db.Close()

	// Reopen and try to load
	db, err = pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	idx2, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Load should fail on corrupt data
	err = idx2.Load(db)
	assert.Error(t, err)
}

// TestSaveMetadata_RestoresEveryField checks that Load restores each metadata field Save wrote.
func TestSaveMetadata_RestoresEveryField(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tmpDir) }()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Set specific values for all metadata fields
	err = idx.Insert(1, []float32{1, 2, 3})
	require.NoError(t, err)
	err = idx.Insert(2, []float32{2, 3, 4})
	require.NoError(t, err)

	// Save should write all metadata
	err = idx.Save(db)
	require.NoError(t, err)

	// Verify all metadata was saved by loading
	idx2, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	err = idx2.Load(db)
	require.NoError(t, err)

	assert.NotEqual(t, uint64(0), idx2.entryPoint.Load())
	assert.NotEqual(t, int32(-1), idx2.maxLayer.Load())
	assert.Equal(t, int32(3), idx2.dimensions.Load())
}

// TestSerializeNodeWithMultipleLayers tests serialization of nodes with connections at multiple layers
func TestSerializeNodeWithMultipleLayers(t *testing.T) {
	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Insert enough nodes to get multi-layer structure
	for i := uint64(1); i <= 100; i++ {
		vector := []float32{float32(i), float32(i * 2)}
		err = idx.Insert(i, vector)
		require.NoError(t, err)
	}

	// Find a node with multiple layers
	var multiLayerNode *HNSWNode
	idx.nodes.Range(func(key, value interface{}) bool {
		node := value.(*HNSWNode)
		if node.Layer > 0 {
			multiLayerNode = node
			return false
		}
		return true
	})

	if multiLayerNode != nil {
		// Serialize and deserialize
		data, err := idx.serializeNode(multiLayerNode)
		require.NoError(t, err)
		assert.Greater(t, len(data), 0)

		// Deserialize
		restored, err := idx.deserializeNode(data)
		require.NoError(t, err)

		assert.Equal(t, multiLayerNode.ID, restored.ID)
		assert.Equal(t, multiLayerNode.Layer, restored.Layer)
		assert.Equal(t, len(multiLayerNode.Vector), len(restored.Vector))
	}
}

// TestSnapshot_RestoreInvalidData tests Restore with corrupted data.
func TestSnapshot_RestoreInvalidData(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Try to restore from invalid data
	invalidData := bytes.NewBuffer([]byte("not valid gob data"))
	err = idx.Restore(invalidData)
	if err == nil {
		t.Error("expected error for invalid restore data")
	}
}

// TestPersistenceErrors checks that Load refuses a corrupt node and restores the stored dimensions.
func TestPersistenceErrors(t *testing.T) {
	t.Run("Load with corrupt node data", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(tmpDir) }()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Write corrupt data
		key := []byte(prefixNode + "00000000000000000001")
		corruptData := []byte{0x00, 0x01, 0x02} // Invalid gob data
		err = db.Set(key, corruptData, pebble.Sync)
		require.NoError(t, err)

		// Load should fail
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx.Load(db)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "deserialize")
	})

	t.Run("loadMetadata success path", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
		require.NoError(t, err)
		defer func() { _ = os.RemoveAll(tmpDir) }()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Write metadata
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)
		err = idx.Insert(1, []float32{1, 2, 3})
		require.NoError(t, err)
		err = idx.Save(db)
		require.NoError(t, err)

		// Load should succeed with valid data
		idx2, err := NewHNSWIndex(nil)
		require.NoError(t, err)
		err = idx2.Load(db)
		assert.NoError(t, err)
		assert.Equal(t, int32(3), idx2.dimensions.Load())
	})
}

// TestSnapshotRestore tests snapshot and restore functionality
func TestSnapshotRestore(t *testing.T) {
	t.Run("snapshot and restore complete index", func(t *testing.T) {
		idx1, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert data
		for i := uint64(1); i <= 10; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx1.Insert(i, vector)
			require.NoError(t, err)
		}

		// Create snapshot
		var buf bytes.Buffer
		err = idx1.Snapshot(&buf)
		require.NoError(t, err)

		// Restore to new index
		idx2, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx2.Restore(&buf)
		require.NoError(t, err)

		// Verify restored index
		assert.Equal(t, idx1.Count(), idx2.Count())
		assert.Equal(t, idx1.dimensions.Load(), idx2.dimensions.Load())
		assert.Equal(t, idx1.maxLayer.Load(), idx2.maxLayer.Load())

		// Verify we can search the restored index
		query := []float32{5, 10}
		results, err := idx2.Search(query, 3)
		require.NoError(t, err)
		assert.Len(t, results, 3)
	})

	t.Run("restore with corrupt data", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Try to restore from corrupt data
		buf := bytes.NewBufferString("corrupt data")
		err = idx.Restore(buf)
		assert.Error(t, err)
	})

	t.Run("snapshot empty index", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		var buf bytes.Buffer
		err = idx.Snapshot(&buf)
		require.NoError(t, err)

		// Should be able to restore empty snapshot
		idx2, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx2.Restore(&buf)
		require.NoError(t, err)
		assert.Equal(t, int64(0), idx2.Count())
	})
}

// TestRestoreDimensionsSet ensures dimensions are set during restore
func TestRestoreDimensionsSet(t *testing.T) {
	idx1, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Insert vectors with specific dimensions
	err = idx1.Insert(1, []float32{1, 2, 3, 4})
	require.NoError(t, err)

	var buf bytes.Buffer
	err = idx1.Snapshot(&buf)
	require.NoError(t, err)

	// Create new index with no dimensions set
	idx2, err := NewHNSWIndex(nil)
	require.NoError(t, err)
	assert.Equal(t, int32(0), idx2.dimensions.Load())

	// Restore should set dimensions
	err = idx2.Restore(&buf)
	require.NoError(t, err)
	assert.Equal(t, int32(4), idx2.dimensions.Load())
}

// TestByteConversionFunctions tests byte conversion helpers
func TestByteConversionFunctions(t *testing.T) {
	t.Run("uint64 conversion", func(t *testing.T) {
		original := uint64(12345678901234)
		bytes := uint64ToBytes(original)
		assert.Len(t, bytes, 8)

		converted := bytesToUint64(bytes)
		assert.Equal(t, original, converted)
	})

	t.Run("int32 conversion", func(t *testing.T) {
		original := int32(-123456)
		bytes := int32ToBytes(original)
		assert.Len(t, bytes, 4)

		converted := bytesToInt32(bytes)
		assert.Equal(t, original, converted)
	})

	t.Run("int conversion", func(t *testing.T) {
		original := 123456
		bytes := intToBytes(original)
		assert.Len(t, bytes, 4)

		converted := bytesToInt(bytes)
		assert.Equal(t, original, converted)
	})
}

// TestPersistenceRoundTrip tests full save/load cycle
func TestPersistenceRoundTrip(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tmpDir) }()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Create and populate index
	idx1, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	for i := uint64(1); i <= 20; i++ {
		vector := []float32{float32(i), float32(i * 2), float32(i * 3)}
		err = idx1.Insert(i, vector)
		require.NoError(t, err)
	}

	// Save to database
	err = idx1.Save(db)
	require.NoError(t, err)

	// Load into new index
	idx2, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	err = idx2.Load(db)
	require.NoError(t, err)

	// Verify indices match
	assert.Equal(t, idx1.Count(), idx2.Count())
	assert.Equal(t, idx1.dimensions.Load(), idx2.dimensions.Load())
	assert.Equal(t, idx1.maxLayer.Load(), idx2.maxLayer.Load())
	assert.Equal(t, idx1.entryPoint.Load(), idx2.entryPoint.Load())

	// Verify search results match
	query := []float32{10, 20, 30}
	results1, err := idx1.Search(query, 5)
	require.NoError(t, err)

	results2, err := idx2.Search(query, 5)
	require.NoError(t, err)

	assert.Equal(t, len(results1), len(results2))
	for i := range results1 {
		assert.Equal(t, results1[i].ID, results2[i].ID)
		assert.InDelta(t, results1[i].Distance, results2[i].Distance, 1e-6)
	}
}

// TestLoadMetadataEmptyDatabase tests loading from empty database
func TestLoadMetadataEmptyDatabase(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "hnsw-test-*")
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(tmpDir) }()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Load from empty database should not error
	err = idx.Load(db)
	require.NoError(t, err)

	// Index should remain empty
	assert.Equal(t, int64(0), idx.Count())
}

// TestWriteError tests io.Writer errors in Snapshot
func TestWriteError(t *testing.T) {
	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	err = idx.Insert(1, []float32{1, 2, 3})
	require.NoError(t, err)

	// Use error writer
	errWriter := &errorWriter{}
	err = idx.Snapshot(errWriter)
	assert.Error(t, err)
}

// errorWriter always returns an error
type errorWriter struct{}

func (e *errorWriter) Write(p []byte) (n int, err error) {
	return 0, io.ErrUnexpectedEOF
}

// TestSerializeNode_WithConnections checks that a connected node survives serialization.
func TestSerializeNode_WithConnections(t *testing.T) {
	t.Run("serializeNode with connections", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert enough nodes to create connections
		for i := uint64(1); i <= 30; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Get a node and serialize it
		node, err := idx.Get(1)
		require.NoError(t, err)

		data, err := idx.serializeNode(node)
		require.NoError(t, err)
		assert.Greater(t, len(data), 0)

		// Should be able to deserialize
		restored, err := idx.deserializeNode(data)
		require.NoError(t, err)
		assert.Equal(t, node.ID, restored.ID)
	})
}
