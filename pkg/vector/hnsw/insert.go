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
	"cmp"
	"container/heap"
	"slices"
	"sort"
)

// insert adds a node to the HNSW graph.
func (idx *HNSWIndex) insert(node *HNSWNode) {
	idx.linkNearest(node, idx.nearestPerLayer(node))
}

// nearestPerLayer returns the nodes nearest to node on each layer from 0 to
// node.Layer, nearest first and without node itself. It changes nothing.
func (idx *HNSWIndex) nearestPerLayer(node *HNSWNode) [][]*candidate {
	ep, err := idx.Get(idx.entryPoint.Load())
	if err != nil {
		return nil
	}
	nearest := []*candidate{
		{id: ep.ID, distance: idx.distanceFunc(node.Vector, ep.Vector)},
	}

	// Search from top layer down to node.Layer + 1
	for layer := int(idx.maxLayer.Load()); layer > node.Layer; layer-- {
		nearest = idx.searchLayer(node.Vector, nearest, 1, layer)
	}

	perLayer := make([][]*candidate, node.Layer+1)
	for layer := node.Layer; layer >= 0; layer-- {
		nearest = idx.searchLayer(node.Vector, nearest, idx.config.EfConstruction, layer)
		// A replaced node, or one a concurrent insert already links to, is
		// found by the search. It still leads the search on the next layer.
		perLayer[layer] = slices.DeleteFunc(slices.Clone(nearest), func(c *candidate) bool {
			return c.id == node.ID
		})
	}
	return perLayer
}

// linkNearest links node on each layer with the nearest of the candidates that
// nearestPerLayer returned for it.
func (idx *HNSWIndex) linkNearest(node *HNSWNode, perLayer [][]*candidate) {
	for layer, candidates := range perLayer {
		for _, c := range idx.selectNeighborsSimple(candidates, idx.connectionLimit(layer)) {
			if neighbor, err := idx.Get(c.id); err == nil {
				idx.link(node, neighbor, layer)
			}
		}
	}
}

// selectNeighborsSimple selects the M nearest neighbors by distance.
// This is simpler than the heuristic and ensures better connectivity.
func (idx *HNSWIndex) selectNeighborsSimple(candidates []*candidate, m int) []*candidate {
	if len(candidates) <= m {
		return candidates
	}

	// Sort candidates by distance
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].distance < candidates[j].distance
	})

	return candidates[:m]
}

// selectNeighborsHeuristic selects neighbors using a heuristic to maintain graph quality.
// This implements the algorithm from the HNSW paper.
func (idx *HNSWIndex) selectNeighborsHeuristic(query []float32, candidates []*candidate, m int) []*candidate {
	if len(candidates) <= m {
		return candidates
	}

	// Sort candidates by distance
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].distance < candidates[j].distance
	})

	result := make([]*candidate, 0, m)
	resultSet := make(map[uint64]bool)

	for _, c := range candidates {
		if len(result) >= m {
			break
		}

		// For better recall, be less aggressive with the heuristic
		// Only reject if the candidate is significantly farther from query
		// than from existing results
		good := true
		if len(result) > 0 {
			for _, r := range result {
				rNode, ok := idx.nodes.Load(r.id)
				if !ok {
					continue
				}

				cNode, ok := idx.nodes.Load(c.id)
				if !ok {
					continue
				}

				cN, cOK := cNode.(*HNSWNode)
				rN, rOK := rNode.(*HNSWNode)
				if !cOK || !rOK {
					continue
				}
				distToResult := idx.distanceFunc(cN.Vector, rN.Vector)
				// Only reject if distance to result is much smaller than distance to query
				// This ensures we don't reject good neighbors
				if distToResult < c.distance*0.8 {
					good = false
					break
				}
			}
		}

		if good && !resultSet[c.id] {
			result = append(result, c)
			resultSet[c.id] = true
		}
	}

	// If we don't have enough neighbors, add the closest ones
	if len(result) < m {
		for _, c := range candidates {
			if len(result) >= m {
				break
			}
			if !resultSet[c.id] {
				result = append(result, c)
				resultSet[c.id] = true
			}
		}
	}

	return result
}

// pruneConnections removes the worst connections to maintain the maximum number.
// A node it drops stays reachable: one of the kept neighbors links to it, or is
// linked to it here.
func (idx *HNSWIndex) pruneConnections(node *HNSWNode, layer, maxConnections int) {
	connections := node.GetConnections(layer)
	if len(connections) <= maxConnections {
		return
	}

	// Build candidates from connections
	candidates := make([]*candidate, 0, len(connections))
	for _, connID := range connections {
		connNode, ok := idx.nodes.Load(connID)
		if !ok {
			continue
		}

		cn, ok := connNode.(*HNSWNode)
		if !ok {
			continue
		}
		dist := idx.distanceFunc(node.Vector, cn.Vector)
		candidates = append(candidates, &candidate{
			id:       connID,
			distance: dist,
		})
	}

	// Select best neighbors using simple selection for pruning
	selected := idx.selectNeighborsSimple(candidates, maxConnections)

	// Update connections
	newConnections := make([]uint64, len(selected))
	for i, c := range selected {
		newConnections[i] = c.id
	}
	// takers are the nodes that stay reachable from node, and reached holds
	// them with everything they link to.
	takers := make([]*HNSWNode, 0, len(candidates))
	reached := make(map[uint64]bool, len(candidates))
	for i, c := range candidates {
		taker, err := idx.Get(c.id)
		if err != nil {
			continue
		}
		if i >= len(selected) && !reached[c.id] && len(takers) > 0 {
			idx.takerFor(taker.Vector, takers, layer).AddConnection(layer, c.id)
		}
		takers = append(takers, taker)
		reached[c.id] = true
		for _, id := range taker.GetConnections(layer) {
			reached[id] = true
		}
	}
	node.SetConnections(layer, newConnections)
}

// takerFor returns the one of nodes, of which there is at least one, that is to
// link to vector: the nearest with room for a link. Of equally near nodes it is
// the one with the fewest links, so that of many equal vectors none collects
// the links to all the others.
func (idx *HNSWIndex) takerFor(vector []float32, nodes []*HNSWNode, layer int) *HNSWNode {
	limit := 2 * idx.connectionLimit(layer)
	return slices.MinFunc(nodes, func(a, b *HNSWNode) int {
		aLinks, bLinks := a.ConnectionCount(layer), b.ConnectionCount(layer)
		if aFull, bFull := aLinks >= limit, bLinks >= limit; aFull != bFull {
			if aFull {
				return 1
			}
			return -1
		}
		return cmp.Or(
			cmp.Compare(idx.distanceFunc(vector, a.Vector), idx.distanceFunc(vector, b.Vector)),
			cmp.Compare(aLinks, bLinks),
		)
	})
}

// getNeighbors returns all neighbors of a node at a specific layer.
func (idx *HNSWIndex) getNeighbors(nodeID uint64, layer int) []*candidate {
	node, ok := idx.nodes.Load(nodeID)
	if !ok {
		return nil
	}

	n, ok := node.(*HNSWNode)
	if !ok {
		return nil
	}
	connections := n.GetConnections(layer)

	neighbors := make([]*candidate, 0, len(connections))
	for _, connID := range connections {
		connNode, ok := idx.nodes.Load(connID)
		if !ok {
			continue
		}

		cn, ok := connNode.(*HNSWNode)
		if !ok {
			continue
		}
		dist := idx.distanceFunc(n.Vector, cn.Vector)
		neighbors = append(neighbors, &candidate{
			id:       connID,
			distance: dist,
		})
	}

	return neighbors
}

// priorityQueue implements a min-heap for candidates.
type priorityQueue []*candidate

func (pq priorityQueue) Len() int { return len(pq) }

func (pq priorityQueue) Less(i, j int) bool {
	return pq[i].distance < pq[j].distance
}

func (pq priorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
}

func (pq *priorityQueue) Push(x interface{}) {
	if item, ok := x.(*candidate); ok {
		*pq = append(*pq, item)
	}
}

func (pq *priorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	*pq = old[0 : n-1]
	return item
}

// maxPriorityQueue implements a max-heap for candidates.
type maxPriorityQueue []*candidate

func (pq maxPriorityQueue) Len() int { return len(pq) }

func (pq maxPriorityQueue) Less(i, j int) bool {
	return pq[i].distance > pq[j].distance
}

func (pq maxPriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
}

func (pq *maxPriorityQueue) Push(x interface{}) {
	if item, ok := x.(*candidate); ok {
		*pq = append(*pq, item)
	}
}

func (pq *maxPriorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	*pq = old[0 : n-1]
	return item
}

// buildCandidateHeap creates a max-heap from a slice of candidates.
func buildCandidateHeap(candidates []*candidate, maxSize int) *maxPriorityQueue {
	h := &maxPriorityQueue{}
	heap.Init(h)

	for _, c := range candidates {
		if h.Len() < maxSize {
			heap.Push(h, c)
		} else if c.distance < (*h)[0].distance {
			heap.Pop(h)
			heap.Push(h, c)
		}
	}

	return h
}
