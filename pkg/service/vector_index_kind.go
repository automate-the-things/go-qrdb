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

package service

import (
	"errors"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/api"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	vectorindex "github.com/jeremyhahn/go-qrdb/pkg/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// defaultIndexType is the index type of a namespace created without one.
const defaultIndexType = "HNSW"

// vectorIndexTypes maps every index-type name a namespace may be created
// with, upper-cased, to its canonical name: the one GetIndexStats reports and
// the gRPC API maps to its enum. IVF_FLAT is the wire name the SDK sends; IVF
// is the one the gRPC and MCP surfaces send.
var vectorIndexTypes = map[string]string{
	"HNSW":     "HNSW",
	"FLAT":     "FLAT",
	"IVF":      "IVF",
	"IVF_FLAT": "IVF",
	"IVF_PQ":   "IVF_PQ",
}

// liveIndexTypes maps each canonical index type built through the live-index
// path (pkg/vector) to its record enum. HNSW is absent: the service builds it
// directly, because the live-index HNSW does not take the namespace's
// index_config.
var liveIndexTypes = map[string]vectorindex.IndexType{
	"FLAT":   vectorindex.IndexFlat,
	"IVF":    vectorindex.IndexIVFFlat,
	"IVF_PQ": vectorindex.IndexIVFPQ,
}

// liveIndexMetrics maps each metric a namespace may be created with to its
// live-index record enum.
var liveIndexMetrics = map[hnsw.DistanceMetric]vectorindex.DistanceMetric{
	hnsw.L2Distance:         vectorindex.DistanceEuclidean,
	hnsw.CosineDistance:     vectorindex.DistanceCosine,
	hnsw.DotProductDistance: vectorindex.DistanceDotProduct,
	hnsw.ManhattanDistance:  vectorindex.DistanceManhattan,
}

// parseIndexType resolves an index-type name, case-insensitively, to its
// canonical name. An empty name is HNSW; any other name not in
// vectorIndexTypes is an *UnknownIndexTypeError.
func parseIndexType(indexType string) (string, error) {
	if indexType == "" {
		return defaultIndexType, nil
	}
	canonical, ok := vectorIndexTypes[strings.ToUpper(indexType)]
	if !ok {
		return "", &UnknownIndexTypeError{IndexType: indexType}
	}
	return canonical, nil
}

// reportedIndexType is the index type ListNamespaces, GetNamespaceInfo and
// GetIndexStats report for a stored
// namespace: the canonical name when the record's type is known, the record's
// own value when it is not.
func reportedIndexType(stored string) string {
	canonical, err := parseIndexType(stored)
	if err != nil {
		return stored
	}
	return canonical
}

// reportedDistanceMetric is the distance metric GetNamespaceInfo and
// GetIndexStats report for a stored namespace: the name it was created with,
// or L2 for a namespace recorded before its metric was.
func reportedDistanceMetric(stored string) string {
	if stored == "" {
		return "L2"
	}
	return stored
}

// parseNamespaceGeometry resolves a namespace's distance metric and index
// type together; every index type implements every metric.
func parseNamespaceGeometry(metricName, indexTypeName string) (hnsw.DistanceMetric, string, error) {
	metric, err := parseDistanceMetric(metricName)
	if err != nil {
		return 0, "", err
	}
	indexType, err := parseIndexType(indexTypeName)
	if err != nil {
		return 0, "", err
	}
	return metric, indexType, nil
}

// checkStoredGeometry refuses a stored namespace record whose distance metric
// or index type this server does not implement, with an
// *UnsupportedNamespaceGeometryError naming the logical namespace and the
// stored value. scoped is the namespace's storage key. A record that parses
// returns nil; the caller builds or reads the namespace as usual.
func checkStoredGeometry(scoped string, info *vector.NamespaceInfo) error {
	if _, err := parseDistanceMetric(info.DistanceMetric); err != nil {
		_, logical := unscopedNamespace(scoped)
		return &UnsupportedNamespaceGeometryError{Namespace: logical, Field: "distance metric", Value: info.DistanceMetric}
	}
	if _, err := parseIndexType(info.IndexType); err != nil {
		_, logical := unscopedNamespace(scoped)
		return &UnsupportedNamespaceGeometryError{Namespace: logical, Field: "index type", Value: info.IndexType}
	}
	return nil
}

// newLiveNamespaceIndex builds a FLAT, IVF or IVF_PQ namespace index through
// vectorindex.NewLiveIndex, the path the replicated engine replays, so the
// index a namespace answers from is the one its record names.
func newLiveNamespaceIndex(info *vector.NamespaceInfo, indexType vectorindex.IndexType, metric hnsw.DistanceMetric, params map[string]string) (interfaces.HNSWIndex, error) {
	live, err := vectorindex.NewLiveIndex(info.Name, vectorindex.NamespaceRecord{
		Dimension:      info.Dimension,
		DistanceMetric: liveIndexMetrics[metric],
		IndexType:      indexType,
		IndexParams:    params,
	})
	if err != nil {
		return nil, err
	}
	return &liveIndexAdapter{namespace: info.Name, live: live, dimension: info.Dimension}, nil
}

// validateIndexConfig refuses the index_config of an IVF_PQ namespace that
// cannot build its index, with an *InvalidVectorError naming the key. The
// index it builds to find out is empty. The other index types take any value.
func validateIndexConfig(info *vector.NamespaceInfo, indexConfig map[string]string) error {
	metric, indexType, err := parseNamespaceGeometry(info.DistanceMetric, info.IndexType)
	if err != nil || liveIndexTypes[indexType] != vectorindex.IndexIVFPQ {
		return nil // An unknown name is refused where the index is opened.
	}
	_, err = newLiveNamespaceIndex(info, vectorindex.IndexIVFPQ, metric, indexConfig)
	if refused, ok := errors.AsType[*api.IVFConfigValidationError](err); ok {
		return &InvalidVectorError{Reason: "index_config: " + refused.Message}
	}
	return err
}

// checkGeometryFeature refuses a create whose index type or metric has a
// record value that needs a cluster feature (vectorindex.IndexTypeFeature,
// vectorindex.MetricFeature) not yet active for this service's group, with
// *VectorMetricNotActiveError. HNSW
// is gated as FLAT and IVF are: its namespace replicates the metric too, and a
// replica running an older binary reads a metric it does not know as L2, so a
// Manhattan HNSW namespace would rank differently on that replica. The gates
// are the ones WithFeatureGates set, else the raft node's. A service with
// neither -- standalone, or a test double -- has every replica running this
// binary, so nothing is refused.
func (v *vectorService) checkGeometryFeature(metric hnsw.DistanceMetric, indexType string) error {
	gates := v.featureGates
	if gates == nil {
		gates, _ = v.raftNode.(FeatureGatedHost)
	}
	if gates == nil {
		return nil
	}
	if needed, gated := vectorindex.IndexTypeFeature(liveIndexTypes[indexType]); gated && !gates.FeatureEnabled(v.shardID, needed) {
		return &VectorMetricNotActiveError{IndexType: indexType, Feature: needed, ShardID: v.shardID}
	}
	if needed, gated := vectorindex.MetricFeature(liveIndexMetrics[metric]); gated && !gates.FeatureEnabled(v.shardID, needed) {
		return &VectorMetricNotActiveError{IndexType: indexType, Feature: needed, ShardID: v.shardID}
	}
	return nil
}

// codedIndex is a live index that holds codes instead of vectors.
type codedIndex interface {
	SearchExact(query []float32, k int, read func(id uint64) ([]float32, error)) ([]vectorindex.IndexHit, error)
	IndexBytes() int64
}

// liveIndexAdapter presents a vectorindex.LiveIndex as the service's
// namespace index. Upsert stands in for Insert, an empty index answers
// hnsw.ErrEmptyIndex as the HNSW index does, and an IVF index below its
// training floor answers *VectorIndexUntrainedError. An IVF_PQ index is below
// that floor from its creation on, so it answers that error while it is empty.
type liveIndexAdapter struct {
	namespace string
	live      vectorindex.LiveIndex
	dimension uint32
}

var _ interfaces.HNSWIndex = (*liveIndexAdapter)(nil)

// Insert adds id, replacing it if present.
func (a *liveIndexAdapter) Insert(id uint64, vec []float32) error {
	return a.live.Upsert(id, vec)
}

// Delete removes id; an absent id is a no-op.
func (a *liveIndexAdapter) Delete(id uint64) error {
	return a.live.Delete(id)
}

// Search returns up to k nearest neighbours of query.
func (a *liveIndexAdapter) Search(query []float32, k int) ([]*interfaces.HNSWSearchResult, error) {
	return a.results(func() ([]vectorindex.IndexHit, error) {
		return a.live.Search(query, k)
	})
}

// SearchExact is Search ranked by the vectors read returns. An index that
// holds whole vectors ranks by them already and does not call read.
func (a *liveIndexAdapter) SearchExact(query []float32, k int, read func(id uint64) ([]float32, error)) ([]*interfaces.HNSWSearchResult, error) {
	coded, ok := a.live.(codedIndex)
	if !ok {
		return a.Search(query, k)
	}
	return a.results(func() ([]vectorindex.IndexHit, error) {
		return coded.SearchExact(query, k, read)
	})
}

// results runs find and returns its hits in the service's form.
func (a *liveIndexAdapter) results(find func() ([]vectorindex.IndexHit, error)) ([]*interfaces.HNSWSearchResult, error) {
	if a.live.Count() == 0 && !a.holdsCodes() {
		return nil, hnsw.ErrEmptyIndex
	}
	hits, err := find()
	switch {
	case errors.Is(err, vectorindex.ErrIndexNotReady):
		_, logical := unscopedNamespace(a.namespace)
		return nil, &VectorIndexUntrainedError{Namespace: logical}
	case err != nil:
		return nil, err
	}
	results := make([]*interfaces.HNSWSearchResult, len(hits))
	for i, hit := range hits {
		results[i] = &interfaces.HNSWSearchResult{ID: hit.ID, Distance: hit.Distance}
	}
	return results, nil
}

// Count returns the number of vectors held.
func (a *liveIndexAdapter) Count() int64 {
	return a.live.Count()
}

// holdsCodes reports whether the index holds codes instead of vectors. Such an
// index picks its candidates by approximate distance, so asking for more of
// them can bring up one nearer than those already offered.
func (a *liveIndexAdapter) holdsCodes() bool {
	_, coded := a.live.(codedIndex)
	return coded
}

// indexBytes returns the measured size of an index of codes. ok is false for
// an index that holds whole vectors, whose size follows from its count.
func (a *liveIndexAdapter) indexBytes() (size uint64, ok bool) {
	coded, ok := a.live.(codedIndex)
	if !ok {
		return 0, false
	}
	return uint64(coded.IndexBytes()), true
}

// GetStats reports the vector count and dimension; a FLAT or IVF index has no
// graph, so its layer and connection figures are zero.
func (a *liveIndexAdapter) GetStats() *interfaces.HNSWStats {
	return &interfaces.HNSWStats{NodeCount: a.live.Count(), Dimensions: int(a.dimension)}
}
