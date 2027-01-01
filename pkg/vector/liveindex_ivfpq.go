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

package vector

import (
	"fmt"
	"sort"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/api"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/ivf"
)

// The index parameters of an IVF_PQ namespace.
const (
	paramNumCentroids  = "num_centroids"
	paramDefaultNProbe = "default_nprobe"
	paramNumSubvectors = "num_subvectors"
	paramNumBits       = "num_bits"
)

const (
	// maxIVFPQCentroids bounds num_centroids, so that no namespace asks for
	// more lists than a node can hold the centroids of.
	maxIVFPQCentroids = 65536
	// maxIVFPQBits is the widest code that fits the byte a code is stored in.
	maxIVFPQBits = 8
	// ivfpqRerankFactor is how many candidates a search ranks by exact
	// distance for each result it returns.
	ivfpqRerankFactor = 8
	// ivfpqMinRerank is the fewest candidates a search ranks by exact
	// distance, so that a small k does not rest on a handful of codes.
	ivfpqMinRerank = 100
	// ivfpqPendingOverhead is what one vector costs beside its components
	// while it waits for the index to train.
	ivfpqPendingOverhead = 88
)

// ivfPQLiveIndex is the live index of an IVF_PQ namespace: the inverted-file
// index holding product-quantized codes. Search ranks by approximate distance;
// SearchExact ranks its best candidates again by the stored vectors.
type ivfPQLiveIndex struct {
	*ivfLiveIndex
}

// newIVFPQLiveIndex refuses parameters out of range with a typed error that
// names the key, so a namespace is validated by building its empty index. The
// checks do not rest on the ivf package, whose own are absent from a build
// without the vector engine: every replica must refuse the same records.
func newIVFPQLiveIndex(namespace string, rec NamespaceRecord) (LiveIndex, error) {
	cfg := ivf.DefaultConfig(int(rec.Dimension))
	cfg.UseQuantization = true
	cfg.DistanceMetric = ivfDistanceMetrics[rec.DistanceMetric]
	cfg.Seed = DeterministicSeed(namespace, rec.TrainingGeneration)

	if err := intParam(rec.IndexParams, paramNumCentroids, maxIVFPQCentroids, &cfg.NumCentroids); err != nil {
		return nil, err
	}
	if cfg.DefaultNProbe > cfg.NumCentroids {
		cfg.DefaultNProbe = cfg.NumCentroids
	}
	if err := intParam(rec.IndexParams, paramDefaultNProbe, cfg.NumCentroids, &cfg.DefaultNProbe); err != nil {
		return nil, err
	}
	if err := intParam(rec.IndexParams, paramNumBits, maxIVFPQBits, &cfg.NumBits); err != nil {
		return nil, err
	}
	if err := intParam(rec.IndexParams, paramNumSubvectors, cfg.Dimensions, &cfg.NumSubvectors); err != nil {
		return nil, err
	}
	if cfg.Dimensions%cfg.NumSubvectors != 0 {
		return nil, invalidIndexParam(fmt.Sprintf("%s (%d) must divide the dimension (%d)",
			paramNumSubvectors, cfg.NumSubvectors, cfg.Dimensions))
	}

	// The lists need as many vectors as there are lists, and the codebooks as
	// many as a code has values.
	floor := cfg.NumCentroids
	if codes := 1 << cfg.NumBits; codes > floor {
		floor = codes
	}
	return &ivfPQLiveIndex{newIVFIndexWithConfig(rec, *cfg, floor)}, nil
}

// intParam reads the integer index parameter key into into, which keeps its
// default when the key is absent, and refuses a value outside 1 to highest.
func intParam(params map[string]string, key string, highest int, into *int) error {
	raw, ok := params[key]
	if !ok {
		return nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > highest {
		return invalidIndexParam(fmt.Sprintf("%s must be a whole number between 1 and %d, got %q", key, highest, raw))
	}
	*into = value
	return nil
}

func invalidIndexParam(message string) error {
	return &indexParamError{err: api.NewIVFConfigValidationError("vector.NewLiveIndex", message)}
}

// indexParamError declares an index parameter out of range a refusal of the
// request: a command that carries one is answered, and apply goes on.
type indexParamError struct {
	err error
}

var _ protocol.RefusalError = (*indexParamError)(nil)

func (e *indexParamError) Error() string { return e.err.Error() }

func (e *indexParamError) Unwrap() error { return e.err }

// Refusal implements protocol.RefusalError.
func (e *indexParamError) Refusal() string { return "invalid index parameter" }

// SearchExact returns up to k nearest neighbours of query, ranked by the
// distance to the vectors read returns. It takes the best candidates of the
// quantized index, several for each result, reads their stored vectors and
// orders them by exact distance, then ID. read returns nil for a vector that
// is no longer stored, which is left out.
//
// It looks at default_nprobe lists. Only when those give fewer than k results
// does it look at more, twice as many each time, until it has k or has seen
// every vector.
func (l *ivfPQLiveIndex) SearchExact(query []float32, k int, read func(id uint64) ([]float32, error)) ([]IndexHit, error) {
	if k <= 0 {
		return nil, nil
	}
	distance := hnsw.GetDistanceFunc(hnswDistanceMetrics[l.rec.DistanceMetric])
	width, nprobe := max(k*ivfpqRerankFactor, ivfpqMinRerank), l.cfg.DefaultNProbe
	for {
		candidates, found, held, err := l.searchLists(query, width, nprobe)
		if err != nil {
			return nil, err
		}
		// Either the width or the lists looked at kept a vector out.
		more := found < held
		if found == width {
			width *= 2
		} else {
			nprobe *= 2
		}
		if more && len(candidates) < k {
			continue
		}
		ranked := make([]IndexHit, 0, len(candidates))
		for _, candidate := range candidates {
			stored, err := read(candidate.ID)
			if err != nil {
				return nil, err
			}
			if stored == nil {
				continue
			}
			ranked = append(ranked, IndexHit{ID: candidate.ID, Distance: distance(query, stored)})
		}
		if more && len(ranked) < k {
			continue
		}
		sort.Slice(ranked, func(i, j int) bool {
			if ranked[i].Distance != ranked[j].Distance {
				return ranked[i].Distance < ranked[j].Distance
			}
			return ranked[i].ID < ranked[j].ID
		})
		if len(ranked) > k {
			ranked = ranked[:k]
		}
		return ranked, nil
	}
}

// IndexBytes returns what the index holds in memory: codes, codebooks and
// centroids once it is trained, and before that the vectors it waits with.
func (l *ivfPQLiveIndex) IndexBytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()

	if reporter, ok := l.index.(interface{ Stats() map[string]interface{} }); ok {
		if held, ok := reporter.Stats()["index_bytes"].(int); ok {
			return int64(held)
		}
	}
	return int64(len(l.pendingIDs)) * (ivfpqPendingOverhead + int64(l.rec.Dimension)*4)
}
