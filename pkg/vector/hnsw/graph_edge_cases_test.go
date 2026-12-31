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
	"container/heap"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCandidateHeap checks that candidateHeap orders candidates by the largest
// distance first.
func TestCandidateHeap(t *testing.T) {
	t.Run("basic heap operations", func(t *testing.T) {
		h := &candidateHeap{}

		// Test Len on empty heap
		assert.Equal(t, 0, h.Len())

		// Push some candidates
		c1 := &candidate{id: 1, distance: 0.5}
		c2 := &candidate{id: 2, distance: 0.3}
		c3 := &candidate{id: 3, distance: 0.7}

		h.Push(c1)
		h.Push(c2)
		h.Push(c3)

		// Test Len
		assert.Equal(t, 3, h.Len())

		// Test Less - candidateHeap is max-heap (distance > comparison)
		assert.True(t, h.Less(2, 0))  // 0.7 > 0.5
		assert.False(t, h.Less(0, 2)) // 0.5 < 0.7

		// Test Swap
		h.Swap(0, 1)
		assert.Equal(t, uint64(2), (*h)[0].id)
		assert.Equal(t, uint64(1), (*h)[1].id)

		// Test Pop
		popped := h.Pop().(*candidate)
		assert.Equal(t, uint64(3), popped.id)
		assert.Equal(t, 2, h.Len())
	})

	t.Run("heap.Interface compatibility", func(t *testing.T) {
		h := &candidateHeap{}
		heap.Init(h)

		// Use heap package functions
		heap.Push(h, &candidate{id: 1, distance: 0.5})
		heap.Push(h, &candidate{id: 2, distance: 0.3})
		heap.Push(h, &candidate{id: 3, distance: 0.7})

		assert.Equal(t, 3, h.Len())

		// Pop from max-heap should give largest distance first
		c1 := heap.Pop(h).(*candidate)
		assert.Equal(t, float32(0.7), c1.distance)

		c2 := heap.Pop(h).(*candidate)
		assert.Equal(t, float32(0.5), c2.distance)

		c3 := heap.Pop(h).(*candidate)
		assert.Equal(t, float32(0.3), c3.distance)

		assert.Equal(t, 0, h.Len())
	})
}

// TestUpdateMaxLayer checks that deletions keep maxLayer at the highest layer of
// the remaining nodes.
func TestUpdateMaxLayer(t *testing.T) {
	t.Run("update max layer after deletion", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert nodes at different layers
		// We need to insert enough nodes to ensure we get nodes at different layers
		for i := uint64(1); i <= 100; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Find the node with the highest layer
		var maxLayerNode *HNSWNode
		idx.nodes.Range(func(key, value interface{}) bool {
			node := value.(*HNSWNode)
			if maxLayerNode == nil || node.Layer > maxLayerNode.Layer {
				maxLayerNode = node
			}
			return true
		})

		require.NotNil(t, maxLayerNode)
		originalMaxLayer := int32(maxLayerNode.Layer)
		assert.Equal(t, originalMaxLayer, idx.maxLayer.Load())

		// Delete the node with the highest layer
		err = idx.Delete(maxLayerNode.ID)
		require.NoError(t, err)

		// updateMaxLayer should have been called
		// The new max layer should be <= original
		newMaxLayer := idx.maxLayer.Load()
		assert.LessOrEqual(t, newMaxLayer, originalMaxLayer)

		// Verify by checking all remaining nodes
		var actualMaxLayer int32 = -1
		idx.nodes.Range(func(key, value interface{}) bool {
			node := value.(*HNSWNode)
			if int32(node.Layer) > actualMaxLayer {
				actualMaxLayer = int32(node.Layer)
			}
			return true
		})

		assert.Equal(t, actualMaxLayer, newMaxLayer)
	})

	t.Run("max layer reset when all nodes deleted", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert and delete all nodes
		for i := uint64(1); i <= 5; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		for i := uint64(1); i <= 5; i++ {
			err = idx.Delete(i)
			require.NoError(t, err)
		}

		// Max layer should be -1 for empty index
		assert.Equal(t, int32(-1), idx.maxLayer.Load())
	})
}

// TestSelectNeighborsHeuristic_DiverseAndMissingCandidates checks the heuristic
// with diverse candidates, with more candidates than M and with missing nodes.
func TestSelectNeighborsHeuristic_DiverseAndMissingCandidates(t *testing.T) {
	t.Run("heuristic with diverse candidates", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert nodes to create a graph
		vectors := [][]float32{
			{0, 0},
			{1, 0},
			{2, 0},
			{3, 0},
			{4, 0},
			{0, 1},
			{0, 2},
		}

		for i, v := range vectors {
			err = idx.Insert(uint64(i+1), v)
			require.NoError(t, err)
		}

		// Create candidates
		query := []float32{0.5, 0}
		candidates := []*candidate{
			{id: 1, distance: 0.5},
			{id: 2, distance: 0.5},
			{id: 3, distance: 1.5},
			{id: 4, distance: 2.5},
			{id: 5, distance: 3.5},
		}

		// Select neighbors using heuristic
		selected := idx.selectNeighborsHeuristic(query, candidates, 3)

		// Node 3 is nearer to the selected node 2 than to the query: it is passed
		// over for a node further away.
		require.Len(t, selected, 3)
		ids := []uint64{selected[0].id, selected[1].id, selected[2].id}
		assert.Subset(t, ids, []uint64{1, 2})
		assert.NotContains(t, ids, uint64(3))
	})

	t.Run("heuristic fills up to M when needed", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert nodes
		for i := uint64(1); i <= 10; i++ {
			vector := []float32{float32(i), 0}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Create many candidates
		query := []float32{5, 0}
		candidates := make([]*candidate, 10)
		for i := 0; i < 10; i++ {
			candidates[i] = &candidate{
				id:       uint64(i + 1),
				distance: float32(i),
			}
		}

		// Request 5 neighbors
		selected := idx.selectNeighborsHeuristic(query, candidates, 5)

		// Should return exactly 5
		assert.Equal(t, 5, len(selected))
	})

	t.Run("heuristic with node lookup failures", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert a few nodes
		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)
		err = idx.Insert(2, []float32{2, 0})
		require.NoError(t, err)

		// Create candidates including non-existent nodes
		query := []float32{1.5, 0}
		candidates := []*candidate{
			{id: 1, distance: 0.5},
			{id: 999, distance: 0.6}, // Non-existent node
			{id: 2, distance: 0.5},
		}

		selected := idx.selectNeighborsHeuristic(query, candidates, 2)

		// The two existing nodes are nearer than the missing one
		require.Len(t, selected, 2)
		assert.ElementsMatch(t, []uint64{1, 2}, []uint64{selected[0].id, selected[1].id})
	})
}

// TestGetNeighborsEdgeCases checks getNeighbors for a missing node and for a connection to a missing node.
func TestGetNeighborsEdgeCases(t *testing.T) {
	t.Run("getNeighbors with missing node", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		neighbors := idx.getNeighbors(999, 0)
		assert.Nil(t, neighbors)
	})

	t.Run("getNeighbors with missing connection", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert nodes
		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)
		err = idx.Insert(2, []float32{2, 0})
		require.NoError(t, err)

		// Manually corrupt connections to reference non-existent node
		node1, _ := idx.Get(1)
		node1.AddConnection(0, 999) // Non-existent node

		neighbors := idx.getNeighbors(1, 0)

		// Should skip the non-existent connection
		require.Len(t, neighbors, 1)
		assert.Equal(t, uint64(2), neighbors[0].id)
	})
}

// TestSearchLayerEdgeCases checks searchLayer with a missing and with a duplicate entry point.
func TestSearchLayerEdgeCases(t *testing.T) {
	t.Run("searchLayer with missing entry point node", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert and then manually create invalid state
		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)

		// Create entry points with invalid node
		entryPoints := []*candidate{
			{id: 999, distance: 0.5}, // Non-existent
		}

		query := []float32{1, 0}
		results := idx.searchLayer(query, entryPoints, 1, 0)

		// Should handle gracefully and return empty or valid results
		assert.NotNil(t, results)
	})

	t.Run("searchLayer with visited entry points", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)

		// Same node in entry points twice
		entryPoints := []*candidate{
			{id: 1, distance: 0.0},
			{id: 1, distance: 0.0}, // Duplicate
		}

		query := []float32{1, 0}
		results := idx.searchLayer(query, entryPoints, 1, 0)

		require.Len(t, results, 1)
		assert.Equal(t, uint64(1), results[0].id)
	})
}

// TestSearchRadiusEdgeCases checks SearchRadius with no result limit and with a limit above the node count.
func TestSearchRadiusEdgeCases(t *testing.T) {
	t.Run("SearchRadius with maxResults = 0", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		for i := uint64(1); i <= 10; i++ {
			err = idx.Insert(i, []float32{float32(i), 0})
			require.NoError(t, err)
		}

		query := []float32{5, 0}
		results, err := idx.SearchRadius(query, 10.0, 0)

		require.NoError(t, err)
		// Should return all within radius when maxResults = 0
		assert.Len(t, results, 10)
	})

	t.Run("SearchRadius with maxResults > nodeCount", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		for i := uint64(1); i <= 5; i++ {
			err = idx.Insert(i, []float32{float32(i), 0})
			require.NoError(t, err)
		}

		query := []float32{3, 0}
		results, err := idx.SearchRadius(query, 10.0, 100)

		require.NoError(t, err)
		assert.Len(t, results, 5)
	})
}

// TestCalculateRecallEdgeCases checks CalculateRecall when k exceeds the results or the ground truth.
func TestCalculateRecallEdgeCases(t *testing.T) {
	t.Run("k larger than results", func(t *testing.T) {
		results := []*SearchResult{
			{ID: 1, Distance: 0.1},
		}
		groundTruth := []*SearchResult{
			{ID: 1, Distance: 0.1},
			{ID: 2, Distance: 0.2},
		}

		recall := CalculateRecall(results, groundTruth, 10)
		assert.Equal(t, 1.0, recall) // 1/1 match
	})

	t.Run("k larger than ground truth", func(t *testing.T) {
		results := []*SearchResult{
			{ID: 1, Distance: 0.1},
			{ID: 2, Distance: 0.2},
		}
		groundTruth := []*SearchResult{
			{ID: 1, Distance: 0.1},
		}

		recall := CalculateRecall(results, groundTruth, 10)
		assert.Equal(t, 1.0, recall) // 1/1 match
	})
}

// TestSearchWithKGreaterThanEf ensures ef is adjusted when k > ef
func TestSearchWithKGreaterThanEf(t *testing.T) {
	config := DefaultConfig()
	config.EfSearch = 10 // Small ef

	idx, err := NewHNSWIndex(config)
	require.NoError(t, err)

	// Insert vectors
	for i := uint64(1); i <= 50; i++ {
		vector := []float32{float32(i), float32(i * 2)}
		err = idx.Insert(i, vector)
		require.NoError(t, err)
	}

	// Search with k > ef
	query := []float32{25, 50}
	results, err := idx.Search(query, 20) // k=20 > ef=10
	require.NoError(t, err)

	// Should still return k results
	assert.Equal(t, 20, len(results))
}

// TestSearchWithZeroK ensures k=0 is handled
func TestSearchWithZeroK(t *testing.T) {
	idx, err := NewHNSWIndex(nil)
	require.NoError(t, err)

	err = idx.Insert(1, []float32{1, 2})
	require.NoError(t, err)

	err = idx.Insert(2, []float32{3, 4})
	require.NoError(t, err)

	query := []float32{1, 2}
	results, err := idx.Search(query, 0) // k=0
	require.NoError(t, err)

	// k=0 is searched as k=1: only the nearest vector is returned
	require.Len(t, results, 1)
	assert.Equal(t, uint64(1), results[0].ID)
}

// TestPruneConnectionsEdgeCases tests pruning logic
func TestPruneConnectionsEdgeCases(t *testing.T) {
	t.Run("prune with exactly maxConnections", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert enough nodes to test pruning
		for i := uint64(1); i <= 50; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Get a node and check its connections
		node, err := idx.Get(1)
		require.NoError(t, err)

		maxConn := idx.config.MMax
		conns := make([]uint64, maxConn)
		for i := range conns {
			conns[i] = uint64(i + 2)
		}
		node.SetConnections(0, conns)

		// At the limit nothing is pruned
		idx.pruneConnections(node, 0, maxConn)
		assert.Equal(t, conns, node.GetConnections(0))
	})

	t.Run("prune with missing connection nodes", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)
		err = idx.Insert(2, []float32{2, 0})
		require.NoError(t, err)

		node, _ := idx.Get(1)

		// Add connection to non-existent node
		node.AddConnection(0, 999)

		// Below the limit the connections stay as they are
		idx.pruneConnections(node, 0, 5)
		assert.ElementsMatch(t, []uint64{2, 999}, node.GetConnections(0))

		// Over the limit the missing node is dropped
		idx.pruneConnections(node, 0, 1)
		assert.Equal(t, []uint64{2}, node.GetConnections(0))
	})
}

// TestSearchBatchErrors tests SearchBatch error handling
func TestSearchBatchErrors(t *testing.T) {
	t.Run("batch search with invalid query", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx.Insert(1, []float32{1, 2, 3})
		require.NoError(t, err)

		// Include an invalid query
		queries := [][]float32{
			{1, 2},    // Wrong dimensions
			{1, 2, 3}, // Correct
		}

		_, err = idx.SearchBatch(queries, 1)
		assert.Error(t, err)
	})

	t.Run("batch search on empty index", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		queries := [][]float32{
			{1, 2, 3},
		}

		_, err = idx.SearchBatch(queries, 1)
		assert.Error(t, err)
	})
}

// TestHNSWIndex_UpdateEntryPoint_NoNodesLeft tests updateEntryPoint when all nodes are deleted.
func TestHNSWIndex_UpdateEntryPoint_NoNodesLeft(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert and delete a node
	if err := idx.Insert(1, []float32{1.0, 2.0, 3.0}); err != nil {
		t.Fatalf("failed to insert: %v", err)
	}

	if err := idx.Delete(1); err != nil {
		t.Fatalf("failed to delete: %v", err)
	}

	// maxLayer should be reset to -1
	if idx.maxLayer.Load() != -1 {
		t.Errorf("expected maxLayer=-1, got %d", idx.maxLayer.Load())
	}
}

// TestHNSWIndex_Delete_UpdatesEntryPointWhenDeleted tests deleting the entry point.
func TestHNSWIndex_Delete_UpdatesEntryPointWhenDeleted(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert multiple nodes
	for i := uint64(1); i <= 5; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	oldEntryPoint := idx.entryPoint.Load()

	// Delete the entry point
	if err := idx.Delete(oldEntryPoint); err != nil {
		t.Fatalf("failed to delete entry point: %v", err)
	}

	// Entry point should have changed
	newEntryPoint := idx.entryPoint.Load()
	if newEntryPoint == oldEntryPoint {
		t.Error("expected entry point to change after deletion")
	}
	checkEntryPoint(t, idx)
}

// TestHNSWIndex_Delete_UpdatesMaxLayerWhenHighLayerDeleted tests deleting node at max layer.
func TestHNSWIndex_Delete_UpdatesMaxLayerWhenHighLayerDeleted(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert many nodes to increase chance of getting high layer nodes
	for i := uint64(1); i <= 50; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	// Find and delete the entry point (which should be at max layer)
	entryPointID := idx.entryPoint.Load()
	if err := idx.Delete(entryPointID); err != nil {
		t.Fatalf("failed to delete: %v", err)
	}

	// Should still function correctly
	if idx.Count() != 49 {
		t.Errorf("expected count=49, got %d", idx.Count())
	}
	checkEntryPoint(t, idx)
}

// TestBuildCandidateHeap_LessThanMaxSize tests buildCandidateHeap with fewer candidates.
func TestBuildCandidateHeap_LessThanMaxSize(t *testing.T) {
	candidates := []*candidate{
		{id: 1, distance: 0.5},
		{id: 2, distance: 0.3},
	}

	heap := buildCandidateHeap(candidates, 5)
	if heap.Len() != 2 {
		t.Errorf("expected heap length 2, got %d", heap.Len())
	}
}

// TestBuildCandidateHeap_ExactMaxSize tests buildCandidateHeap with exact max size.
func TestBuildCandidateHeap_ExactMaxSize(t *testing.T) {
	candidates := []*candidate{
		{id: 1, distance: 0.5},
		{id: 2, distance: 0.3},
		{id: 3, distance: 0.7},
	}

	heap := buildCandidateHeap(candidates, 3)
	if heap.Len() != 3 {
		t.Errorf("expected heap length 3, got %d", heap.Len())
	}
}

// TestBuildCandidateHeap_MoreThanMaxSize tests buildCandidateHeap with more candidates.
func TestBuildCandidateHeap_MoreThanMaxSize(t *testing.T) {
	candidates := []*candidate{
		{id: 1, distance: 0.5},
		{id: 2, distance: 0.3},
		{id: 3, distance: 0.7},
		{id: 4, distance: 0.1},
		{id: 5, distance: 0.9},
	}

	heap := buildCandidateHeap(candidates, 3)
	if heap.Len() != 3 {
		t.Errorf("expected heap length 3, got %d", heap.Len())
	}
}

// TestSelectNeighborsHeuristic_LessThanM tests heuristic with fewer candidates than M.
func TestSelectNeighborsHeuristic_LessThanM(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert nodes
	for i := uint64(1); i <= 2; i++ {
		if err := idx.Insert(i, []float32{float32(i), float32(i) * 2, float32(i) * 3}); err != nil {
			t.Fatalf("failed to insert %d: %v", i, err)
		}
	}

	candidates := []*candidate{
		{id: 1, distance: 0.1},
		{id: 2, distance: 0.2},
	}

	query := []float32{1.0, 2.0, 3.0}
	result := idx.selectNeighborsHeuristic(query, candidates, 5)

	// Should return all candidates since we have fewer than M
	if len(result) != 2 {
		t.Errorf("expected 2 results, got %d", len(result))
	}
}

// TestSelectNeighborsSimple_FewerThanM tests simple selection with fewer candidates.
func TestSelectNeighborsSimple_FewerThanM(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	candidates := []*candidate{
		{id: 1, distance: 0.5},
		{id: 2, distance: 0.3},
	}

	result := idx.selectNeighborsSimple(candidates, 5)
	if len(result) != 2 {
		t.Errorf("expected 2 results, got %d", len(result))
	}
}

// TestSelectNeighborsSimple_MoreThanM tests simple selection with more candidates.
func TestSelectNeighborsSimple_MoreThanM(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	candidates := []*candidate{
		{id: 1, distance: 0.5},
		{id: 2, distance: 0.3},
		{id: 3, distance: 0.7},
		{id: 4, distance: 0.1},
	}

	result := idx.selectNeighborsSimple(candidates, 2)
	if len(result) != 2 {
		t.Errorf("expected 2 results, got %d", len(result))
	}

	// Should have the two closest
	if result[0].distance != 0.1 || result[1].distance != 0.3 {
		t.Error("expected closest neighbors to be selected")
	}
}

// TestPruneConnections_NoNeedToPrune tests pruneConnections when no pruning needed.
func TestPruneConnections_NoNeedToPrune(t *testing.T) {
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

	node, err := idx.Get(1)
	if err != nil {
		t.Fatalf("failed to get node: %v", err)
	}

	initialConns := len(node.GetConnections(0))

	// Prune with max higher than current connections
	idx.pruneConnections(node, 0, 100)

	// Should be unchanged
	if len(node.GetConnections(0)) != initialConns {
		t.Error("connections should be unchanged when no pruning needed")
	}
}

// TestSelectNeighborsHeuristic_CandidateRejection tests the rejection logic in heuristic.
func TestSelectNeighborsHeuristic_CandidateRejection(t *testing.T) {
	idx, err := NewHNSWIndex(DefaultConfig())
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Insert nodes with specific vectors to test heuristic rejection
	vectors := [][]float32{
		{1.0, 0.0, 0.0},  // id=1
		{1.0, 0.01, 0.0}, // id=2 - very close to id=1
		{0.0, 1.0, 0.0},  // id=3 - different direction
		{0.0, 0.0, 1.0},  // id=4 - different direction
	}

	for i, v := range vectors {
		if err := idx.Insert(uint64(i+1), v); err != nil {
			t.Fatalf("failed to insert %d: %v", i+1, err)
		}
	}

	// Create candidates where id=2 should be rejected due to being too close to id=1
	candidates := []*candidate{
		{id: 1, distance: 0.1},
		{id: 2, distance: 0.11}, // Close to query but very close to id=1
		{id: 3, distance: 0.5},
		{id: 4, distance: 0.6},
	}

	query := []float32{1.0, 0.0, 0.0}
	result := idx.selectNeighborsHeuristic(query, candidates, 3)

	// The diverse candidates are selected and id=2 is not
	ids := make([]uint64, 0, len(result))
	for _, c := range result {
		ids = append(ids, c.id)
	}
	if !slices.Equal(ids, []uint64{1, 3, 4}) {
		t.Errorf("expected [1 3 4], got %v", ids)
	}
}

// TestSelectNeighborsHeuristic_ClusteredCandidates checks the heuristic with
// candidates close to each other and with a candidate missing from the index.
func TestSelectNeighborsHeuristic_ClusteredCandidates(t *testing.T) {
	t.Run("heuristic with clustered candidates", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Create a cluster of nearby points
		for i := uint64(1); i <= 10; i++ {
			x := float32(i) * 0.1 // Points at 0.1, 0.2, 0.3, etc.
			vector := []float32{x, 0}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Query near the cluster
		query := []float32{0.5, 0}

		// Create candidates that are all close to each other
		candidates := []*candidate{
			{id: 5, distance: 0.0},
			{id: 4, distance: 0.1},
			{id: 6, distance: 0.1},
			{id: 3, distance: 0.2},
			{id: 7, distance: 0.2},
		}

		// Heuristic should reject some clustered points
		selected := idx.selectNeighborsHeuristic(query, candidates, 2)
		assert.LessOrEqual(t, len(selected), 2)
	})

	t.Run("heuristic when nodes not found during comparison", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		err = idx.Insert(1, []float32{1, 0})
		require.NoError(t, err)

		query := []float32{1, 0}

		// Mix of valid and invalid node IDs
		candidates := []*candidate{
			{id: 1, distance: 0.0},
			{id: 999, distance: 0.1}, // Invalid - won't be found in comparison
		}

		selected := idx.selectNeighborsHeuristic(query, candidates, 2)
		// Should still return valid results
		assert.Greater(t, len(selected), 0)
	})
}

// TestInsert_ManyNodesPopulateBaseLayer checks that many inserts leave nodes at layer 0.
func TestInsert_ManyNodesPopulateBaseLayer(t *testing.T) {
	t.Run("insert with varying layers", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert enough nodes that some are likely to land above layer 0
		for i := uint64(1); i <= 200; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Verify structure
		assert.Greater(t, idx.Count(), int64(0))

		// Check that we have nodes at different layers
		layerCounts := make(map[int]int)
		idx.nodes.Range(func(key, value interface{}) bool {
			node := value.(*HNSWNode)
			layerCounts[node.Layer]++
			return true
		})

		// Should have nodes at layer 0 at minimum
		assert.Greater(t, layerCounts[0], 0)
	})
}

// TestSearchRadius_EmptyIndexAndResultLimit checks SearchRadius on an empty index
// and its stop at maxResults.
func TestSearchRadius_EmptyIndexAndResultLimit(t *testing.T) {
	t.Run("SearchRadius returns empty index error", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		query := []float32{1, 2}
		_, err = idx.SearchRadius(query, 1.0, 10)
		assert.Error(t, err)
		assert.Equal(t, ErrInvalidVector, err)
	})

	t.Run("SearchRadius early termination at maxResults", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert many points that will be within radius
		for i := uint64(1); i <= 50; i++ {
			err = idx.Insert(i, []float32{float32(i % 10), 0})
			require.NoError(t, err)
		}

		query := []float32{5, 0}
		results, err := idx.SearchRadius(query, 10.0, 3)
		require.NoError(t, err)

		// Should stop at maxResults
		assert.Equal(t, 3, len(results))
	})
}

// TestSearch_AfterDeletes checks that a search still returns k results after deletes.
func TestSearch_AfterDeletes(t *testing.T) {
	t.Run("insert, search, delete, search again", func(t *testing.T) {
		idx, err := NewHNSWIndex(nil)
		require.NoError(t, err)

		// Insert nodes
		for i := uint64(1); i <= 50; i++ {
			vector := []float32{float32(i), float32(i * 2)}
			err = idx.Insert(i, vector)
			require.NoError(t, err)
		}

		// Search
		query := []float32{25, 50}
		results1, err := idx.Search(query, 10)
		require.NoError(t, err)
		assert.Len(t, results1, 10)

		// Delete some nodes
		for i := uint64(20); i <= 30; i++ {
			err = idx.Delete(i)
			require.NoError(t, err)
		}

		// Search again
		results2, err := idx.Search(query, 10)
		require.NoError(t, err)
		assert.Len(t, results2, 10)

		// Results should be different after deletions
		// (though exact matches may vary)
	})
}
