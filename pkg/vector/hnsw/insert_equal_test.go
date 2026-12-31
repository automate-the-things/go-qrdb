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

import "testing"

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
