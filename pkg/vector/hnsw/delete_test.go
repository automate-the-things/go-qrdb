//go:build qrdb_vector

package hnsw

import (
	"math/rand"
	"slices"
	"testing"
)

// newLineIndex returns an index over the given IDs, each at (id, 0), all on
// layer 0 and with no connections, so a test can wire the graph it needs.
func newLineIndex(t *testing.T, ids ...uint64) *HNSWIndex {
	t.Helper()
	config := DefaultConfig()
	config.M, config.MMax = 2, 4
	idx, err := NewHNSWIndex(config)
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}
	for _, id := range ids {
		if err := idx.InsertAtLayer(id, []float32{float32(id), 0}, 0); err != nil {
			t.Fatalf("InsertAtLayer(%d): %v", id, err)
		}
	}
	for _, id := range ids {
		wire(t, idx, id)
	}
	return idx
}

// wire sets the layer 0 connections of a node.
func wire(t *testing.T, idx *HNSWIndex, id uint64, neighbors ...uint64) {
	t.Helper()
	node, err := idx.Get(id)
	if err != nil {
		t.Fatalf("Get(%d): %v", id, err)
	}
	node.SetConnections(0, neighbors)
}

// newBridgeIndex returns an index of two groups, 1-3 and 5-7, that only
// vector 4 joins.
func newBridgeIndex(t *testing.T) *HNSWIndex {
	t.Helper()
	idx := newLineIndex(t, 1, 2, 3, 4, 5, 6, 7)
	wire(t, idx, 1, 2, 3, 4)
	wire(t, idx, 2, 1, 3, 4)
	wire(t, idx, 3, 1, 2, 4)
	wire(t, idx, 4, 1, 2, 3, 5, 6, 7)
	wire(t, idx, 5, 6, 7, 4)
	wire(t, idx, 6, 5, 7, 4)
	wire(t, idx, 7, 5, 6, 4)
	return idx
}

// requireAllFound fails the test unless a search as wide as the index returns
// exactly the wanted IDs, for a query near each of them.
func requireAllFound(t *testing.T, idx *HNSWIndex, want ...uint64) {
	t.Helper()
	slices.Sort(want)
	for _, id := range want {
		node, err := idx.Get(id)
		if err != nil {
			t.Fatalf("Get(%d): %v", id, err)
		}
		results, err := idx.Search(node.Vector, len(want)+1)
		if err != nil {
			t.Fatalf("Search near %d: %v", id, err)
		}
		found := make([]uint64, len(results))
		for i, r := range results {
			found[i] = r.ID
		}
		slices.Sort(found)
		if !slices.Equal(found, want) {
			t.Fatalf("a search near %d found %v, want %v", id, found, want)
		}
	}
}

// TestHNSWIndex_DeleteKeepsTheOthersReachable deletes the one vector that
// joins two groups. A search still finds every vector of both.
func TestHNSWIndex_DeleteKeepsTheOthersReachable(t *testing.T) {
	idx := newBridgeIndex(t)
	if err := idx.Delete(4); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	requireAllFound(t, idx, 1, 2, 3, 5, 6, 7)
}

// TestHNSWIndex_DeleteKeepsOneWayNeighborsReachable deletes a vector whose
// links were pruned to one direction: 1 reaches 2 through it, 3 links to it
// and is linked from it no more.
func TestHNSWIndex_DeleteKeepsOneWayNeighborsReachable(t *testing.T) {
	idx := newLineIndex(t, 1, 2, 3, 4)
	wire(t, idx, 1, 3, 4)
	wire(t, idx, 3, 1, 4)
	wire(t, idx, 4, 2)
	wire(t, idx, 2, 4)

	if err := idx.Delete(4); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	results, err := idx.Search([]float32{2, 0}, 3)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("a search found %d vectors, want 3", len(results))
	}
}

// TestHNSWIndex_ChurnKeepsEveryVectorReachable inserts and deletes vectors at
// random in an index with a small M. After every step a search finds every
// vector the index holds.
func TestHNSWIndex_ChurnKeepsEveryVectorReachable(t *testing.T) {
	const ids, steps = 80, 600

	for seed := range int64(3) {
		config := DefaultConfig()
		config.M, config.MMax = 2, 4
		idx, err := NewHNSWIndex(config)
		if err != nil {
			t.Fatalf("NewHNSWIndex: %v", err)
		}
		rng := rand.New(rand.NewSource(seed))
		held := map[uint64]bool{}

		for step := range steps {
			id := uint64(rng.Intn(ids)) + 1
			if held[id] {
				err = idx.Delete(id)
				delete(held, id)
			} else {
				err = idx.Insert(id, []float32{rng.Float32(), rng.Float32()})
				held[id] = true
			}
			if err != nil {
				t.Fatalf("seed %d step %d, vector %d: %v", seed, step, id, err)
			}
			if len(held) == 0 {
				continue
			}
			results, err := idx.Search([]float32{rng.Float32(), rng.Float32()}, ids)
			if err != nil {
				t.Fatalf("seed %d step %d: Search: %v", seed, step, err)
			}
			if len(results) != len(held) {
				t.Fatalf("seed %d step %d: a search found %d of %d vectors", seed, step, len(results), len(held))
			}
			checkEntryPoint(t, idx)
		}
	}
}
