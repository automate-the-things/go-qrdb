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
	"slices"
)

// replace gives the vector stored under id a new value, on the layer it
// already has. A search that runs at the same time ranks the vector by its old
// value or by the new one, and never misses it. The vectors that were linked
// through the old value stay linked to each other. An id the index does not
// hold is refused with ErrNotFound.
func (idx *HNSWIndex) replace(id uint64, vector []float32) error {
	idx.structureMu.Lock()
	defer idx.structureMu.Unlock()

	old, err := idx.Get(id)
	if err != nil {
		return err
	}
	if len(vector) != int(idx.dimensions.Load()) {
		return ErrInvalidVector
	}

	// Everything that costs distance calculations is worked out before
	// searches are held back.
	node := NewNode(id, vector, old.Layer)
	nearest := idx.nearestPerLayer(node)
	gaps := idx.gapsWithout(old)

	idx.viewMu.Lock()
	defer idx.viewMu.Unlock()

	for _, gap := range gaps {
		for _, neighbor := range gap.neighbors {
			neighbor.RemoveConnection(gap.layer, id)
		}
	}
	// A node that links to id without a link back keeps its link, so the new
	// value must lead to the old neighbors: the nearest of them is enough,
	// since they are joined to each other.
	idx.nodes.Store(id, node)
	for _, gap := range gaps {
		idx.closeGap(gap)
		idx.link(node, idx.nearestNode(vector, gap.neighbors), gap.layer)
	}
	idx.linkNearest(node, nearest)
	return nil
}

// gap is what taking a node out of a layer leaves behind: the nodes it linked
// to, and the links that join those nodes to each other again.
type gap struct {
	layer     int
	neighbors []*HNSWNode
	joins     [][2]*HNSWNode
}

// gapsWithout returns the gap that taking node out leaves on each layer where
// it links to another node. It changes nothing. The caller holds structureMu.
func (idx *HNSWIndex) gapsWithout(node *HNSWNode) []gap {
	var gaps []gap
	for _, layer := range node.linkedLayers() {
		var neighbors []*HNSWNode
		for _, id := range node.GetConnections(layer) {
			if neighbor, err := idx.Get(id); err == nil && id != node.ID {
				neighbors = append(neighbors, neighbor)
			}
		}
		if len(neighbors) > 0 {
			gaps = append(gaps, gap{layer: layer, neighbors: neighbors, joins: idx.joins(neighbors, layer)})
		}
	}
	return gaps
}

// span is the link between two nodes: one they already have, or a missing one
// of the given length.
type span struct {
	linked bool
	length float32
}

// compare orders a link that exists before every missing one, and the missing
// ones by length.
func (s span) compare(other span) int {
	if s.linked != other.linked {
		if s.linked {
			return -1
		}
		return 1
	}
	return cmp.Compare(s.length, other.length)
}

// joins returns the shortest links that, with the two-way links the nodes
// already have on the layer, lead from each of the nodes to every other: the
// missing part of a minimum spanning tree, by Prim's algorithm.
func (idx *HNSWIndex) joins(nodes []*HNSWNode, layer int) [][2]*HNSWNode {
	linked := make([]map[uint64]bool, len(nodes))
	for i, node := range nodes {
		linked[i] = make(map[uint64]bool)
		for _, id := range node.GetConnections(layer) {
			linked[i][id] = true
		}
	}
	// Whether a link exists is kept apart from its length: a distance may be
	// any float32, an infinite one included.
	between := func(i, j int) span {
		if linked[i][nodes[j].ID] && linked[j][nodes[i].ID] {
			return span{linked: true}
		}
		return span{length: idx.distanceFunc(nodes[i].Vector, nodes[j].Vector)}
	}

	// shortest[i] is the shortest link from the tree, which starts as the
	// first node, to node i, and via[i] the tree's end of it.
	shortest := make([]span, len(nodes))
	via := make([]int, len(nodes))
	outside := make([]int, 0, len(nodes))
	for i := 1; i < len(nodes); i++ {
		shortest[i] = between(0, i)
		outside = append(outside, i)
	}

	var joins [][2]*HNSWNode
	for len(outside) > 0 {
		next := slices.MinFunc(outside, func(a, b int) int { return shortest[a].compare(shortest[b]) })
		outside = slices.DeleteFunc(outside, func(i int) bool { return i == next })
		if !shortest[next].linked {
			joins = append(joins, [2]*HNSWNode{nodes[via[next]], nodes[next]})
		}
		for _, i := range outside {
			if link := between(next, i); link.compare(shortest[i]) < 0 {
				shortest[i], via[i] = link, next
			}
		}
	}
	return joins
}

// closeGap adds the links that join the gap's nodes to each other.
func (idx *HNSWIndex) closeGap(g gap) {
	for _, join := range g.joins {
		idx.link(join[0], join[1], g.layer)
	}
}

// link connects two nodes on a layer, in both directions.
func (idx *HNSWIndex) link(a, b *HNSWNode, layer int) {
	idx.linkTo(a, b.ID, layer)
	idx.linkTo(b, a.ID, layer)
}

// linkTo adds a link from node to the node id on a layer. A node may go over
// its connection limit for a while: at twice the limit it is pruned back to it.
func (idx *HNSWIndex) linkTo(node *HNSWNode, id uint64, layer int) {
	node.AddConnection(layer, id)
	if limit := idx.connectionLimit(layer); node.ConnectionCount(layer) > 2*limit {
		idx.pruneConnections(node, layer, limit)
	}
}

// connectionLimit returns the number of connections a node keeps on a layer.
func (idx *HNSWIndex) connectionLimit(layer int) int {
	if layer == 0 {
		return idx.config.MMax
	}
	return idx.config.M
}

// nearestNode returns the one of nodes, of which there is at least one, that is
// nearest to vector.
func (idx *HNSWIndex) nearestNode(vector []float32, nodes []*HNSWNode) *HNSWNode {
	nearest := nodes[0]
	shortest := idx.distanceFunc(vector, nearest.Vector)
	for _, node := range nodes[1:] {
		if distance := idx.distanceFunc(vector, node.Vector); distance < shortest {
			nearest, shortest = node, distance
		}
	}
	return nearest
}

// inbound returns, for each layer, the nodes that link to id, ordered by ID.
func (idx *HNSWIndex) inbound(id uint64) map[int][]*HNSWNode {
	sources := make(map[int][]*HNSWNode)
	idx.nodes.Range(func(_, value interface{}) bool {
		if node, ok := value.(*HNSWNode); ok && node.ID != id {
			for _, layer := range node.layersLinkedTo(id) {
				sources[layer] = append(sources[layer], node)
			}
		}
		return true
	})
	for _, nodes := range sources {
		slices.SortFunc(nodes, func(a, b *HNSWNode) int { return cmp.Compare(a.ID, b.ID) })
	}
	return sources
}
