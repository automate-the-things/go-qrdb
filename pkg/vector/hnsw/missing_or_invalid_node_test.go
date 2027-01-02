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
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// highestLayer returns the highest layer of the index's valid nodes, or -1 when
// it has none.
func highestLayer(idx *HNSWIndex) int32 {
	highest := int32(-1)
	idx.nodes.Range(func(_, value interface{}) bool {
		if node, ok := value.(*HNSWNode); ok {
			highest = max(highest, int32(node.Layer))
		}
		return true
	})
	return highest
}

// checkEntryPoint fails the test unless the entry point is a valid node on the
// highest layer, and that layer is the index's maximum.
func checkEntryPoint(t *testing.T, idx *HNSWIndex) {
	t.Helper()
	entry, err := idx.Get(idx.entryPoint.Load())
	if err != nil {
		t.Fatalf("entry point %d is not a valid node: %v", idx.entryPoint.Load(), err)
	}
	highest := highestLayer(idx)
	if int32(entry.Layer) != highest || idx.maxLayer.Load() != highest {
		t.Errorf("entry point on layer %d, maxLayer %d, want both %d", entry.Layer, idx.maxLayer.Load(), highest)
	}
}

// TestHNSWIndex_Get_TypeAssertionFailure tests type assertion failure in Get.
func TestHNSWIndex_Get_TypeAssertionFailure(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Store something that's not *HNSWNode
	idx.nodes.Store(uint64(999), "not a node")

	// Get should fail with ErrInternal
	_, err = idx.Get(999)
	if err == nil {
		t.Fatal("expected error for type assertion failure")
	}
	if !errors.Is(err, ErrInternal) {
		t.Errorf("expected ErrInternal, got %v", err)
	}
}

// TestHNSWIndex_Delete_TypeAssertionFailure tests type assertion failure in Delete.
func TestHNSWIndex_Delete_TypeAssertionFailure(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Store something that's not *HNSWNode
	idx.nodes.Store(uint64(999), "not a node")

	// Delete should fail with ErrInternal
	err = idx.Delete(999)
	if err == nil {
		t.Fatal("expected error for type assertion failure")
	}
	if !errors.Is(err, ErrInternal) {
		t.Errorf("expected ErrInternal, got %v", err)
	}
}

// TestHNSWIndex_Search_EntryPointTypeAssertionFail tests Search when entry point is not *HNSWNode.
func TestHNSWIndex_Search_EntryPointTypeAssertionFail(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert a valid node first
	if err := idx.Insert(1, []float32{1.0, 2.0, 3.0}); err != nil {
		t.Fatalf("failed to insert: %v", err)
	}

	// Replace the entry point node with invalid type
	idx.nodes.Store(uint64(1), "not a node")

	// Search should fail with ErrInternal
	_, err = idx.Search([]float32{1.0, 2.0, 3.0}, 1)
	if err == nil {
		t.Fatal("expected error for type assertion failure")
	}
	if !errors.Is(err, ErrInternal) {
		t.Errorf("expected ErrInternal, got %v", err)
	}
}

// TestHNSWIndex_Search_EntryPointNotFound tests Search when entry point is not found.
func TestHNSWIndex_Search_EntryPointNotFound(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert a valid node first
	if err := idx.Insert(1, []float32{1.0, 2.0, 3.0}); err != nil {
		t.Fatalf("failed to insert: %v", err)
	}

	// Delete the entry point node without going through Delete method
	idx.nodes.Delete(uint64(1))

	// Search should fail with ErrNotFound
	_, err = idx.Search([]float32{1.0, 2.0, 3.0}, 1)
	if err == nil {
		t.Fatal("expected error for missing entry point")
	}
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

// TestHNSWIndex_UpdateEntryPoint_TypeAssertionSkip tests updateEntryPoint skips invalid nodes.
func TestHNSWIndex_UpdateEntryPoint_TypeAssertionSkip(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert valid nodes
	for i := uint64(1); i <= 3; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Add an invalid node
	idx.nodes.Store(uint64(999), "not a node")

	// Delete the entry point to trigger updateEntryPoint
	entryPointID := idx.entryPoint.Load()
	if err := idx.Delete(entryPointID); err != nil {
		t.Fatalf("failed to delete: %v", err)
	}

	// Should still work, just skipping the invalid node
	if idx.nodeCount.Load() != 2 {
		t.Errorf("expected nodeCount=2, got %d", idx.nodeCount.Load())
	}
	checkEntryPoint(t, idx)
}

// TestHNSWIndex_UpdateMaxLayer_TypeAssertionSkip tests updateMaxLayer skips invalid nodes.
func TestHNSWIndex_UpdateMaxLayer_TypeAssertionSkip(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert valid nodes
	for i := uint64(1); i <= 3; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Add an invalid node
	idx.nodes.Store(uint64(999), "not a node")

	// updateMaxLayer replaces a wrong value with the highest valid layer
	idx.maxLayer.Store(99)
	idx.updateMaxLayer()

	if want := highestLayer(idx); idx.maxLayer.Load() != want {
		t.Errorf("expected maxLayer=%d, got %d", want, idx.maxLayer.Load())
	}
}

// TestGetNeighbors_NodeNotFound tests getNeighbors when node doesn't exist.
func TestGetNeighbors_NodeNotFound(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Get neighbors for non-existent node
	neighbors := idx.getNeighbors(999, 0)
	if neighbors != nil {
		t.Error("expected nil for non-existent node")
	}
}

// TestGetNeighbors_TypeAssertionFailure tests getNeighbors with invalid node type.
func TestGetNeighbors_TypeAssertionFailure(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Store invalid node
	idx.nodes.Store(uint64(999), "not a node")

	// Get neighbors should return nil
	neighbors := idx.getNeighbors(999, 0)
	if neighbors != nil {
		t.Error("expected nil for invalid node type")
	}
}

// TestSelectNeighborsHeuristic_NodeLoadFailures tests heuristic with missing nodes.
func TestSelectNeighborsHeuristic_NodeLoadFailures(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert some nodes
	for i := uint64(1); i <= 5; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Create candidates including a non-existent node
	candidates := []*candidate{
		{id: 1, distance: 0.1},
		{id: 999, distance: 0.2}, // Non-existent
		{id: 2, distance: 0.3},
	}

	// Should still work, just skipping missing nodes
	query := []float32{1.0, 2.0, 3.0}
	result := idx.selectNeighborsHeuristic(query, candidates, 3)
	if len(result) == 0 {
		t.Error("expected some results even with missing nodes")
	}
}

// TestSelectNeighborsHeuristic_WithTypeAssertionFailures tests heuristic with invalid node types.
func TestSelectNeighborsHeuristic_WithTypeAssertionFailures(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert some valid nodes
	for i := uint64(1); i <= 3; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Add an invalid node
	idx.nodes.Store(uint64(999), "not a node")

	candidates := []*candidate{
		{id: 1, distance: 0.1},
		{id: 999, distance: 0.15}, // Invalid type
		{id: 2, distance: 0.2},
	}

	query := []float32{1.0, 2.0, 3.0}
	result := idx.selectNeighborsHeuristic(query, candidates, 3)

	// Should still return results
	if len(result) == 0 {
		t.Error("expected results")
	}
}

// TestPruneConnections_WithMissingNodes tests pruneConnections when some connected nodes are missing.
func TestPruneConnections_WithMissingNodes(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert nodes
	for i := uint64(1); i <= 5; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	node, err := idx.Get(1)
	if err != nil {
		t.Fatalf("failed to get node: %v", err)
	}

	// Add a connection to a non-existent node
	node.AddConnection(0, 999)

	// Prune should still work, ignoring missing nodes
	idx.pruneConnections(node, 0, 2)

	// Only the two nearest valid nodes stay connected
	conns := node.GetConnections(0)
	slices.Sort(conns)
	if !slices.Equal(conns, []uint64{2, 3}) {
		t.Errorf("expected connections [2 3], got %v", conns)
	}
}

// TestPruneConnections_WithInvalidNodeTypes tests pruneConnections with invalid node types.
func TestPruneConnections_WithInvalidNodeTypes(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert nodes
	for i := uint64(1); i <= 5; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	node, err := idx.Get(1)
	if err != nil {
		t.Fatalf("failed to get node: %v", err)
	}

	// Store invalid node type
	idx.nodes.Store(uint64(888), "not a node")

	// Add a connection to the invalid node
	node.AddConnection(0, 888)

	// Prune should still work
	idx.pruneConnections(node, 0, 2)

	// Only the two nearest valid nodes stay connected
	conns := node.GetConnections(0)
	slices.Sort(conns)
	if !slices.Equal(conns, []uint64{2, 3}) {
		t.Errorf("expected connections [2 3], got %v", conns)
	}
}

// TestInsert_EntryPointTypeAssertionFail tests insert when entry point has wrong type.
func TestInsert_EntryPointTypeAssertionFail(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert first node
	if err := idx.Insert(1, []float32{1, 2, 3}); err != nil {
		t.Fatalf("failed to insert: %v", err)
	}

	// Replace entry point with invalid type
	idx.nodes.Store(idx.entryPoint.Load(), "not a node")

	// Create new node manually
	node := NewNode(2, []float32{4, 5, 6}, 0)

	// insert should handle type assertion failure gracefully
	idx.insert(node)

	// The node stays unconnected and the entry point is unchanged
	if n := node.ConnectionCount(0); n != 0 {
		t.Errorf("expected no connections, got %d", n)
	}
	if idx.entryPoint.Load() != 1 {
		t.Errorf("expected entry point 1, got %d", idx.entryPoint.Load())
	}
}

// TestDelete_RangeWithInvalidTypes tests Delete handles invalid types in Range.
func TestDelete_RangeWithInvalidTypes(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert nodes
	for i := uint64(1); i <= 3; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Add invalid node type
	idx.nodes.Store(uint64(999), "not a node")

	// Delete should still work, skipping invalid nodes
	if err := idx.Delete(1); err != nil {
		t.Fatalf("failed to delete: %v", err)
	}

	// Verify deletion
	if idx.Count() != 2 {
		t.Errorf("expected count=2, got %d", idx.Count())
	}
}

// TestHNSWIndex_GetStats_WithInvalidNodeTypes tests GetStats skips invalid node types.
func TestHNSWIndex_GetStats_WithInvalidNodeTypes(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert some valid nodes
	for i := uint64(1); i <= 3; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Add an invalid node type
	idx.nodes.Store(uint64(999), "not a node")

	// GetStats should still work
	stats := idx.GetStats()
	if stats == nil {
		t.Fatal("expected non-nil stats")
	}
	// The invalid node doesn't affect the count as it's in sync.Map but not counted
	if stats.NodeCount != 3 {
		t.Errorf("expected NodeCount=3, got %d", stats.NodeCount)
	}
}

// TestSnapshot_WithInvalidNodeTypes tests Snapshot skips invalid node types.
func TestSnapshot_WithInvalidNodeTypes(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert valid nodes
	for i := uint64(1); i <= 3; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Add invalid node type
	idx.nodes.Store(uint64(999), "not a node")

	// Snapshot should still work
	var buf bytes.Buffer
	err = idx.Snapshot(&buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify we can restore
	idx2, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	err = idx2.Restore(&buf)
	if err != nil {
		t.Fatalf("failed to restore: %v", err)
	}

	// Should have 3 valid nodes (not the invalid one)
	if idx2.Count() != 3 {
		t.Errorf("expected 3 nodes after restore, got %d", idx2.Count())
	}
}

// TestSelectNeighborsHeuristic_OnlyMissingNodes checks the heuristic when no candidate is in the index.
func TestSelectNeighborsHeuristic_OnlyMissingNodes(t *testing.T) {
	t.Run("selectNeighborsHeuristic with missing nodes", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)

		query := []float32{1, 0}

		// Create candidates with non-existent IDs
		candidates := []*candidate{
			{id: 999, distance: 0.1},  // Does not exist
			{id: 1000, distance: 0.2}, // Does not exist
		}

		selected := idx.selectNeighborsHeuristic(query, candidates, 2)
		// Might return fewer than requested due to missing nodes
		assert.LessOrEqual(t, len(selected), 2)
	})
}

// TestInsertEntryPointNotFound tests the early return path in insert
func TestInsertEntryPointNotFound(t *testing.T) {
	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Insert first node
	err = idx.Insert(1, []float32{1, 2})
	require.NoError(t, err)

	// Corrupt entry point
	idx.entryPoint.Store(9999)

	// Insert should handle missing entry point (early return in insert function)
	err = idx.Insert(2, []float32{2, 3})
	require.NoError(t, err)

	// Node should still be added to the index
	assert.Equal(t, int64(2), idx.Count())
}

// TestInsertErrorHandling ensures insert handles edge cases
func TestInsertErrorHandling(t *testing.T) {
	t.Run("insert when entry point lookup fails", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert first node
		err = idx.Insert(1, []float32{1, 2})
		require.NoError(t, err)

		// Manually corrupt the entry point
		idx.entryPoint.Store(999) // Non-existent node

		// Next insert should handle missing entry point
		err = idx.Insert(2, []float32{2, 3})
		// The insert function returns early if entry point is not found
		require.NoError(t, err)

		// The vector is stored without a connection
		assert.Equal(t, int64(2), idx.Count())
		node, err := idx.Get(2)
		require.NoError(t, err)
		assert.Equal(t, 0, node.ConnectionCount(0))
	})
}

// TestSearchNotFoundEntryPoint tests when entry point is not found
func TestSearchNotFoundEntryPoint(t *testing.T) {
	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	// Insert a node to set dimensions
	err = idx.Insert(1, []float32{1, 2})
	require.NoError(t, err)

	// Corrupt entry point to invalid ID
	idx.entryPoint.Store(9999)

	query := []float32{1, 2}
	_, err = idx.Search(query, 1)
	assert.Error(t, err)
	assert.Equal(t, ErrNotFound, err)
}
