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
	"errors"
	"math"
	"math/rand"
	"testing"
)

// TestHNSWIndex_InsertAtLayerRefusesALayerOutOfRange checks that an insert on
// a layer the index does not support leaves the index as it was, empty or not.
func TestHNSWIndex_InsertAtLayerRefusesALayerOutOfRange(t *testing.T) {
	for _, layer := range []int{math.MinInt, -2, -1, maxNodeLayer + 1, math.MaxInt} {
		idx, err := NewHNSWIndex(nil)
		if err != nil {
			t.Fatalf("NewHNSWIndex: %v", err)
		}
		if err := idx.InsertAtLayer(1, []float32{1, 0, 0}, layer); !errors.Is(err, ErrInvalidOperation) {
			t.Errorf("layer %d, empty index: error = %v, want ErrInvalidOperation", layer, err)
		}
		if count, dimensions := idx.Count(), idx.dimensions.Load(); count != 0 || dimensions != 0 {
			t.Errorf("layer %d: %d vectors of dimension %d in the index, want it empty", layer, count, dimensions)
		}

		if err := idx.InsertAtLayer(1, []float32{1, 0}, 0); err != nil {
			t.Fatalf("InsertAtLayer(1): %v", err)
		}
		if err := idx.InsertAtLayer(2, []float32{2, 0}, layer); !errors.Is(err, ErrInvalidOperation) {
			t.Errorf("layer %d: error = %v, want ErrInvalidOperation", layer, err)
		}
		if _, err := idx.Get(2); !errors.Is(err, ErrNotFound) {
			t.Errorf("layer %d: Get of the refused vector: error = %v, want ErrNotFound", layer, err)
		}
		if count, top := idx.Count(), idx.maxLayer.Load(); count != 1 || top != 0 {
			t.Errorf("layer %d: %d vectors up to layer %d, want 1 on layer 0", layer, count, top)
		}
		requireAllFound(t, idx, 1)
	}
}

// A large Ml draws layers above the highest one the index supports. Insert
// takes the vector all the same, and a search finds it.
func TestHNSWIndex_InsertTakesEveryVectorWithALargeMl(t *testing.T) {
	// Of the draws of the index's fixed seed, the 101st and the 118th are the
	// first above maxNodeLayer with this Ml. The draws before the 91st are
	// passed over, which keeps the graph small.
	const skipped, count = 90, 30
	idx, err := NewHNSWIndex(&Config{M: 2, MMax: 4, EfConstruction: 8, EfSearch: 8, Ml: 1000, DistanceMetric: L2Distance})
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}
	for range skipped {
		idx.selectLayer()
	}
	ids := make([]uint64, 0, count)
	for id := uint64(1); id <= count; id++ {
		if err := idx.Insert(id, []float32{float32(id)}); err != nil {
			t.Fatalf("Insert(%d): %v", id, err)
		}
		ids = append(ids, id)
	}
	if top := idx.maxLayer.Load(); top != maxNodeLayer {
		t.Errorf("the highest layer is %d, want %d", top, maxNodeLayer)
	}
	requireAllFound(t, idx, ids...)
}

// zeroSource is a random source whose every draw is 0, for which the layer
// formula gives infinity.
type zeroSource struct{}

func (zeroSource) Int63() int64 { return 0 }
func (zeroSource) Seed(int64)   {}

// TestHNSWIndex_SelectLayerStaysInRange checks the drawn layer for the
// smallest and the largest Ml, with ordinary draws and with a draw of 0.
func TestHNSWIndex_SelectLayerStaysInRange(t *testing.T) {
	for _, ml := range []float64{math.SmallestNonzeroFloat64, 1, 1000, math.MaxFloat64, math.Inf(1)} {
		idx, err := NewHNSWIndex(&Config{M: 2, EfConstruction: 8, EfSearch: 8, Ml: ml})
		if err != nil {
			t.Fatalf("NewHNSWIndex with Ml %g: %v", ml, err)
		}
		for range 1000 {
			if layer := idx.selectLayer(); layer < 0 || layer > maxNodeLayer {
				t.Fatalf("Ml %g: layer %d, want 0 to %d", ml, layer, maxNodeLayer)
			}
		}
		idx.rng = rand.New(zeroSource{})
		if layer := idx.selectLayer(); layer != maxNodeLayer {
			t.Errorf("Ml %g: a draw of 0 gives layer %d, want %d", ml, layer, maxNodeLayer)
		}
	}
}

// Equal vectors are all equally near to each other. Each one must stay
// reachable, and none may collect the links to all the others.
func TestHNSWIndex_EqualVectorsStayReachableWithBoundedConnections(t *testing.T) {
	const count = 1000
	idx, err := NewHNSWIndex(nil)
	if err != nil {
		t.Fatalf("NewHNSWIndex: %v", err)
	}
	for id := uint64(1); id <= count; id++ {
		if err := idx.Insert(id, []float32{1, 2, 3, 4}); err != nil {
			t.Fatalf("Insert(%d): %v", id, err)
		}
	}

	start := idx.entryPoint.Load()
	reached := map[uint64]bool{start: true}
	for queue := []uint64{start}; len(queue) > 0; queue = queue[1:] {
		node, err := idx.Get(queue[0])
		if err != nil {
			t.Fatalf("Get(%d): %v", queue[0], err)
		}
		links := node.GetConnections(0)
		if limit := 2 * idx.connectionLimit(0); len(links) > limit {
			t.Errorf("vector %d has %d connections, want at most %d", node.ID, len(links), limit)
		}
		for _, id := range links {
			if !reached[id] {
				reached[id] = true
				queue = append(queue, id)
			}
		}
	}
	if len(reached) != count {
		t.Errorf("%d of %d equal vectors are reachable", len(reached), count)
	}
}
