//go:build qrdb_vector

package hnsw

import (
	"errors"
	"math/rand"
	"slices"
	"sync"
	"testing"
)

// TestHNSWIndex_ReplaceKeepsTheOthersReachable moves the one vector that
// joins two groups. A search still finds every vector, by its new value.
func TestHNSWIndex_ReplaceKeepsTheOthersReachable(t *testing.T) {
	idx := newBridgeIndex(t)
	if err := idx.replace(4, []float32{-50, 0}); err != nil {
		t.Fatalf("Replace: %v", err)
	}
	requireAllFound(t, idx, 1, 2, 3, 4, 5, 6, 7)
	if count := idx.Count(); count != 7 {
		t.Errorf("Count = %d, want 7", count)
	}
	results, err := idx.Search([]float32{-50, 0}, 1)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(results) != 1 || results[0].ID != 4 || results[0].Distance != 0 {
		t.Errorf("the nearest to the new value is %+v, want vector 4 at distance 0", results)
	}
}

// TestHNSWIndex_InfiniteDistancesKeepEveryVectorReachable takes the vector that
// joins two others out of its place. The dot product of the two is beyond the
// float32 range, so their distance is negative infinity. They still get a link.
func TestHNSWIndex_InfiniteDistancesKeepEveryVectorReachable(t *testing.T) {
	newIndex := func(t *testing.T, first []float32) *HNSWIndex {
		t.Helper()
		config := DefaultConfig()
		config.EfConstruction = 1
		config.DistanceMetric = DotProductDistance
		idx, err := NewHNSWIndex(config)
		if err != nil {
			t.Fatalf("NewHNSWIndex: %v", err)
		}
		for i, vector := range [][]float32{first, {1e20, 0}, {1e20, 0}} {
			if err := idx.InsertAtLayer(uint64(i)+1, vector, 0); err != nil {
				t.Fatalf("InsertAtLayer(%d): %v", i+1, err)
			}
		}
		return idx
	}

	t.Run("equal vectors", func(t *testing.T) {
		idx := newIndex(t, []float32{1e20, 0})
		if err := idx.replace(1, []float32{0, 1}); err != nil {
			t.Fatalf("Replace: %v", err)
		}
		requireAllFound(t, idx, 1, 2, 3)
	})

	// bridge returns an index whose entry point is the only link between the
	// two other vectors.
	bridge := func(t *testing.T) *HNSWIndex {
		t.Helper()
		idx := newIndex(t, []float32{1, 0})
		wire(t, idx, 1, 2, 3)
		wire(t, idx, 2, 1)
		wire(t, idx, 3, 1)
		return idx
	}
	t.Run("entry point replaced by a zero vector", func(t *testing.T) {
		idx := bridge(t)
		if err := idx.replace(1, []float32{0, 0}); err != nil {
			t.Fatalf("Replace: %v", err)
		}
		requireAllFound(t, idx, 1, 2, 3)
	})
	t.Run("entry point deleted", func(t *testing.T) {
		idx := bridge(t)
		if err := idx.Delete(1); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		requireAllFound(t, idx, 2, 3)
	})
}

// TestHNSWIndex_ReplaceRefuses checks that a refused replacement leaves the
// index as it was.
func TestHNSWIndex_ReplaceRefuses(t *testing.T) {
	idx := newLineIndex(t, 1)
	if err := idx.replace(2, []float32{0, 0}); !errors.Is(err, ErrNotFound) {
		t.Errorf("Replace of an unknown vector: error = %v, want ErrNotFound", err)
	}
	if err := idx.replace(1, []float32{0, 0, 0}); !errors.Is(err, ErrInvalidVector) {
		t.Errorf("Replace with another dimension: error = %v, want ErrInvalidVector", err)
	}
	node, err := idx.Get(1)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !slices.Equal(node.Vector, []float32{1, 0}) {
		t.Errorf("stored value = %v, want the old one", node.Vector)
	}
	requireAllFound(t, idx, 1)
}

// TestHNSWIndex_ReplaceChurnKeepsEveryVectorReachable replaces vectors at
// random between inserts and deletes, on several layers. After every step a
// search finds every vector, and the nearest one is the one replaced.
func TestHNSWIndex_ReplaceChurnKeepsEveryVectorReachable(t *testing.T) {
	const ids, steps = 80, 600

	for seed := range int64(3) {
		config := DefaultConfig()
		config.M, config.MMax = 2, 4
		idx, err := NewHNSWIndex(config)
		if err != nil {
			t.Fatalf("NewHNSWIndex: %v", err)
		}
		rng := rand.New(rand.NewSource(seed))
		held := int64(0)

		for step := range steps {
			id, value := uint64(rng.Intn(ids))+1, []float32{rng.Float32(), rng.Float32()}
			err := idx.replace(id, value)
			if errors.Is(err, ErrNotFound) {
				err = idx.Insert(id, value)
				held++
			}
			if err != nil {
				t.Fatalf("seed %d step %d, vector %d: %v", seed, step, id, err)
			}
			results, err := idx.Search(value, ids)
			if err != nil {
				t.Fatalf("seed %d step %d: Search: %v", seed, step, err)
			}
			if int64(len(results)) != held || idx.Count() != held {
				t.Fatalf("seed %d step %d: a search found %d vectors and Count is %d, want %d", seed, step, len(results), idx.Count(), held)
			}
			if results[0].ID != id || results[0].Distance != 0 {
				t.Fatalf("seed %d step %d: nearest = %+v, want vector %d at distance 0", seed, step, results[0], id)
			}
			checkEntryPoint(t, idx)

			if other := uint64(rng.Intn(ids)) + 1; step%5 == 0 && idx.Delete(other) == nil {
				held--
			}
		}
	}
}

// TestHNSWIndex_RepeatedReplaceKeepsTheConnectionsBounded replaces every
// vector many times. The graph does not grow with the number of overwrites.
func TestHNSWIndex_RepeatedReplaceKeepsTheConnectionsBounded(t *testing.T) {
	const ids, rounds = 100, 20

	config := DefaultConfig()
	config.M, config.MMax = 4, 8
	idx, err := NewHNSWIndex(config)
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}
	rng := rand.New(rand.NewSource(1))
	value := func() []float32 { return []float32{rng.Float32(), rng.Float32(), rng.Float32()} }
	for id := range uint64(ids) {
		if err := idx.Insert(id+1, value()); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}
	for range rounds {
		for id := range uint64(ids) {
			if err := idx.replace(id+1, value()); err != nil {
				t.Fatalf("Replace: %v", err)
			}
		}
	}
	// A node is pruned at twice its limit on each layer.
	limit := float64(2*config.MMax + 2*config.M)
	if average := idx.GetStats().AvgConnections; average > limit {
		t.Errorf("average connections = %.1f after %d rounds, want at most %.0f", average, rounds, limit)
	}
}

// TestHNSWIndex_SearchDuringReplaceFindsEveryVector replaces vectors while
// searches run. Every search finds every vector.
func TestHNSWIndex_SearchDuringReplaceFindsEveryVector(t *testing.T) {
	const searchers, replacements = 4, 500

	for _, ids := range [][]uint64{{1}, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}} {
		idx := newLineIndex(t)
		for _, id := range ids {
			if err := idx.Insert(id, []float32{float32(id), 0}); err != nil {
				t.Fatalf("Insert: %v", err)
			}
		}

		done := make(chan struct{})
		misses := make([]int, searchers)
		errs := make([]error, searchers)
		var wg sync.WaitGroup
		for i := range searchers {
			wg.Go(func() {
				for {
					select {
					case <-done:
						return
					default:
					}
					results, err := idx.Search([]float32{0, 0}, len(ids))
					if err != nil {
						errs[i] = err
						return
					}
					if len(results) != len(ids) {
						misses[i]++
					}
				}
			})
		}
		for n := range replacements {
			if err := idx.replace(ids[n%len(ids)], []float32{float32(n), 1}); err != nil {
				t.Errorf("Replace: %v", err)
			}
		}
		close(done)
		wg.Wait()

		for i := range searchers {
			if errs[i] != nil || misses[i] > 0 {
				t.Errorf("%d vectors, searcher %d: %d searches missed a vector, error = %v", len(ids), i, misses[i], errs[i])
			}
		}
	}
}
