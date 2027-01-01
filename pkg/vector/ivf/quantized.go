//go:build qrdb_vector

// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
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

package ivf

import (
	"math"
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/api"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/quantization"
)

const (
	// quantizedEntryOverhead is what one indexed vector costs beside its code:
	// its ID, held once in its list and once as a map key, and the map entries
	// that find its list and its metadata.
	quantizedEntryOverhead = 88
	// float32Bytes is the size of one stored vector component.
	float32Bytes = 4
)

// pqList is one inverted list of a quantized index: the IDs, and their codes
// end to end, one byte per subvector.
type pqList struct {
	IDs   []string
	Codes []byte
}

// quantizedLists is what an index with UseQuantization holds instead of whole
// vectors. The vector itself is not kept: a caller that needs an exact
// distance reads it from where it is stored.
type quantizedLists struct {
	quantizer *quantization.PQQuantizer
	lists     []pqList
	listOf    map[string]int
	metadata  map[string]map[string]interface{}
}

// newQuantizedLists returns empty lists for numCentroids clusters.
func newQuantizedLists(quantizer *quantization.PQQuantizer, numCentroids int) *quantizedLists {
	return &quantizedLists{
		quantizer: quantizer,
		lists:     make([]pqList, numCentroids),
		listOf:    make(map[string]int),
		metadata:  make(map[string]map[string]interface{}),
	}
}

// trainQuantizer builds the codebooks of config from vectors. A seeded
// configuration gives the same codebooks for the same vectors.
func trainQuantizer(config *Config, vectors [][]float32) (*quantization.PQQuantizer, error) {
	quantizer, err := quantization.NewPQQuantizer(config.Dimensions, config.NumSubvectors, config.NumBits)
	if err != nil {
		return nil, err
	}
	if config.Seed != 0 {
		err = quantizer.TrainSeeded(vectors, uint64(config.Seed))
	} else {
		err = quantizer.Train(vectors)
	}
	if err != nil {
		return nil, err
	}
	return quantizer, nil
}

// add encodes vector into list.
func (q *quantizedLists) add(id string, vector []float32, list int, metadata map[string]interface{}) error {
	codes, err := q.quantizer.Encode(vector)
	if err != nil {
		return err
	}
	q.lists[list].IDs = append(q.lists[list].IDs, id)
	q.lists[list].Codes = append(q.lists[list].Codes, codes...)
	q.listOf[id] = list
	if metadata != nil {
		q.metadata[id] = metadata
	}
	return nil
}

// remove drops id and reports whether it was held.
func (q *quantizedLists) remove(id string) bool {
	at, ok := q.listOf[id]
	if !ok {
		return false
	}
	list := &q.lists[at]
	m := q.quantizer.EncodedSize()
	for i, held := range list.IDs {
		if held != id {
			continue
		}
		last := len(list.IDs) - 1
		list.IDs[i] = list.IDs[last]
		copy(list.Codes[i*m:(i+1)*m], list.Codes[last*m:])
		list.IDs[last] = ""
		list.IDs = list.IDs[:last]
		list.Codes = list.Codes[:last*m]
		break
	}
	delete(q.listOf, id)
	delete(q.metadata, id)
	return true
}

// search ranks the codes of the lists probed by their approximate distance to
// query and returns the k nearest, or all of them when they are fewer.
func (q *quantizedLists) search(query []float32, probed []int, k int, metric DistanceMetric) ([]Result, error) {
	table, err := q.distanceTable(query, metric)
	if err != nil {
		return nil, err
	}
	m := q.quantizer.EncodedSize()
	candidates := make([]Result, 0, min(k, len(q.listOf)))
	for _, at := range probed {
		list := q.lists[at]
		for i, id := range list.IDs {
			sum := q.quantizer.AsymmetricDistanceFromTable(table, list.Codes[i*m:(i+1)*m])
			candidates = append(candidates, Result{ID: id, Distance: tableDistance(metric, sum), Metadata: q.metadata[id]})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Distance != candidates[j].Distance {
			return candidates[i].Distance < candidates[j].Distance
		}
		return candidates[i].ID < candidates[j].ID
	})
	if len(candidates) > k {
		candidates = candidates[:k]
	}
	return candidates, nil
}

// tableMetrics maps each metric to the one whose distances over the subvectors
// make up the table. A cosine index holds unit vectors, whose cosine distance
// is half their squared Euclidean distance. The table takes that form and not
// the dot product, because a code stands for a vector of not quite length one,
// and a dot product would rank the longer codes first.
var tableMetrics = map[DistanceMetric]hnsw.DistanceMetric{
	L2Distance:         hnsw.L2Distance,
	CosineDistance:     hnsw.L2Distance,
	DotProductDistance: hnsw.DotProductDistance,
	ManhattanDistance:  hnsw.ManhattanDistance,
}

// distanceTable precomputes the distance of every subvector of query to every
// code, in a form that adds up over the subvectors: Euclidean distance is
// squared, because the distances themselves do not add.
func (q *quantizedLists) distanceTable(query []float32, metric DistanceMetric) ([][]float32, error) {
	table, err := q.quantizer.ComputeDistanceTable(query, tableMetrics[metric])
	if err != nil {
		return nil, err
	}
	if tableMetrics[metric] == hnsw.L2Distance {
		for _, row := range table {
			for c, distance := range row {
				row[c] = distance * distance
			}
		}
	}
	return table, nil
}

// tableDistance turns the sum of a vector's table entries into its distance.
func tableDistance(metric DistanceMetric, sum float32) float32 {
	switch metric {
	case L2Distance:
		return float32(math.Sqrt(float64(sum)))
	case CosineDistance:
		return sum / 2
	default:
		return sum
	}
}

// bytes is what the lists and the codebooks take in memory.
func (q *quantizedLists) bytes() int {
	codebooks := q.quantizer.NCentroids() * q.quantizer.Dimensions() * float32Bytes
	return len(q.listOf)*(quantizedEntryOverhead+q.quantizer.EncodedSize()) + codebooks
}

// restoreQuantizedLists rebuilds the lists of a persisted index, refusing any
// whose shape would make a later search read past its codes.
func restoreQuantizedLists(persisted *ivfPersisted) (*quantizedLists, error) {
	if persisted.Quantizer == nil && len(persisted.QuantizedLists) == 0 && len(persisted.Lists) > 0 {
		return nil, api.NewIVFConfigValidationError("ivf.Unmarshal",
			"the index asks for quantization but was saved with whole vectors; train a new index from them")
	}
	if persisted.Quantizer == nil || !persisted.Quantizer.IsTrained() {
		return nil, api.NewIVFConfigValidationError("ivf.Unmarshal", "quantized index has no codebooks")
	}
	if len(persisted.QuantizedLists) != len(persisted.Centroids) {
		return nil, api.NewIVFConfigValidationError("ivf.Unmarshal", "quantized list count does not match the centroids")
	}
	if persisted.Quantizer.Dimensions() != persisted.Config.Dimensions {
		return nil, api.NewIVFConfigValidationError("ivf.Unmarshal", "codebook dimensions do not match the index")
	}
	q := newQuantizedLists(persisted.Quantizer, len(persisted.QuantizedLists))
	m, codes := persisted.Quantizer.EncodedSize(), persisted.Quantizer.NCentroids()
	for at, list := range persisted.QuantizedLists {
		if len(list.Codes) != len(list.IDs)*m {
			return nil, api.NewIVFConfigValidationError("ivf.Unmarshal", "quantized list is truncated")
		}
		for _, code := range list.Codes {
			if int(code) >= codes {
				return nil, api.NewIVFConfigValidationError("ivf.Unmarshal", "quantized list holds a code outside its codebook")
			}
		}
		for _, id := range list.IDs {
			q.listOf[id] = at
		}
	}
	q.lists = persisted.QuantizedLists
	if persisted.QuantizedMetadata != nil {
		q.metadata = persisted.QuantizedMetadata
	}
	return q, nil
}

// unitVector returns vector scaled to length one. A zero vector has no
// direction and is returned as it is.
func unitVector(vector []float32) []float32 {
	var sum float64
	for _, x := range vector {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return vector
	}
	norm := math.Sqrt(sum)
	unit := make([]float32, len(vector))
	for i, x := range vector {
		unit[i] = float32(float64(x) / norm)
	}
	return unit
}
