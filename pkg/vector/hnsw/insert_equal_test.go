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
