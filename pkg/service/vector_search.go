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

package service

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

const (
	// filteredSearchFactor is how many times K the first round of a filtered
	// search asks the index for.
	filteredSearchFactor = 2
	// searchWidenFactor is how much wider each further round is.
	searchWidenFactor = 4
)

// efSearcher is the optional side of a namespace index that takes a search
// width for one call. Only an HNSW index has it: a FLAT or IVF index has no
// such width, so a request's ef_search does nothing there.
type efSearcher interface {
	SearchWithEf(query []float32, k, ef int) ([]*interfaces.HNSWSearchResult, error)
}

// exactSearcher is the optional side of a namespace index that ranks by
// vectors it reads from the store, because it holds codes of its own.
type exactSearcher interface {
	SearchExact(query []float32, k int, read func(id uint64) ([]float32, error)) ([]*interfaces.HNSWSearchResult, error)
}

// vectorSearchOutcome is what one similarity search found.
type vectorSearchOutcome struct {
	results []*VectorSearchResult
	// candidates is how many vectors the index offered, before the filter and
	// the score bound.
	candidates int
	// indexType is the canonical type of the index that was searched.
	indexType string
	// duration is the time the search took.
	duration time.Duration
}

// similarityScore turns the distance an index computed into the similarity a
// caller reads: higher is more similar, for every metric.
func similarityScore(metric hnsw.DistanceMetric, distance float32) float32 {
	switch metric {
	case hnsw.CosineDistance:
		return 1 - distance
	case hnsw.DotProductDistance:
		return 0 - distance
	default:
		// Euclidean and Manhattan: 1 for an identical vector, toward 0 as the
		// distance grows.
		return 1 / (1 + distance)
	}
}

// validateSearchOptions refuses the option values no search can honour.
func validateSearchOptions(efSearch int, minScore *float32) error {
	if efSearch < 0 {
		return &InvalidVectorError{Reason: "ef_search cannot be negative"}
	}
	if minScore != nil && math.IsNaN(float64(*minScore)) {
		return &InvalidVectorError{Reason: "min_score must be a number"}
	}
	return nil
}

// validateFilterOperator refuses every way of combining filters but AND, the
// only one there is. An empty operator is AND.
func validateFilterOperator(operator string) error {
	if operator == "" || strings.EqualFold(operator, "AND") {
		return nil
	}
	return &InvalidVectorError{Reason: "filter_operator " + operator + " is not supported: filters are combined with AND"}
}

// validateHybridSearchRequest refuses a hybrid request that names an option
// the search does not have.
func validateHybridSearchRequest(req *HybridSearchRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if err := validateFilterOperator(req.FilterOperator); err != nil {
		return err
	}
	if req.RerankingAlgorithm != "" {
		return &InvalidVectorError{Reason: "reranking_algorithm is not supported"}
	}
	return nil
}

// searchVectors runs one similarity search: the K best vectors that match the
// request's filter and reach its score bound, best first. exclude, when set,
// names a vector that is never part of the answer.
func (v *vectorService) searchVectors(ctx context.Context, req *SearchSimilarRequest, exclude *uint64) (*vectorSearchOutcome, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("search_similar").Observe(time.Since(start).Seconds())
			v.metrics.searchesPerformed.Inc()
		}
	}()

	if err := v.validateSearchSimilarRequest(req); err != nil {
		return nil, v.searchFailed("invalid_input", err)
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	index, err := v.ensureHNSWIndex(ctx, scoped)
	if err != nil {
		return nil, v.namespaceUnsearchable(req.Namespace, err)
	}
	info, err := v.storage.GetNamespaceInfo(ctx, scoped)
	if err != nil {
		return nil, v.namespaceUnsearchable(req.Namespace, err)
	}
	metric, err := parseDistanceMetric(info.DistanceMetric)
	if err != nil {
		return nil, v.namespaceUnsearchable(req.Namespace, err)
	}

	search := &candidateSearch{
		storage: v.storage,
		index:   index,
		metric:  metric,
		scoped:  scoped,
		req:     req,
		exclude: exclude,
		loaded:  make(map[uint64]*vector.VectorValue),
	}
	searchStart := time.Now()
	outcome, err := search.run(ctx)
	if err != nil {
		if errors.Is(err, hnsw.ErrEmptyIndex) {
			return &vectorSearchOutcome{
				results:   []*VectorSearchResult{},
				indexType: reportedIndexType(info.IndexType),
				duration:  time.Since(searchStart),
			}, nil
		}
		if untrained, ok := errors.AsType[*VectorIndexUntrainedError](err); ok {
			return nil, untrained
		}
		return nil, v.searchFailed("search_failed", err)
	}
	outcome.indexType = reportedIndexType(info.IndexType)
	outcome.duration = time.Since(searchStart)
	return outcome, nil
}

// searchFailed counts a failed search under reason and returns err.
func (v *vectorService) searchFailed(reason string, err error) error {
	if v.metrics != nil {
		v.metrics.operationErrors.With("search_similar", reason).Inc()
	}
	return err
}

// namespaceUnsearchable types the failure to open a namespace for a search.
func (v *vectorService) namespaceUnsearchable(namespace string, err error) error {
	if unsupported, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
		return v.searchFailed("unsupported_geometry", unsupported)
	}
	typed := vectorStorageError("open namespace index", namespace, 0, err)
	if _, ok := errors.AsType[*NamespaceNotFoundError](typed); ok {
		return v.searchFailed("namespace_not_found", typed)
	}
	return v.searchFailed("index_unavailable", typed)
}

// candidateSearch asks one namespace index for candidates and keeps those the
// request accepts.
type candidateSearch struct {
	storage vector.Storage
	index   interfaces.HNSWIndex
	metric  hnsw.DistanceMetric
	scoped  string
	req     *SearchSimilarRequest
	exclude *uint64
	// loaded holds the stored vectors read so far; nil marks one that is gone.
	loaded map[uint64]*vector.VectorValue
}

// run asks the index for ever more candidates until K are accepted or no more
// can be. A FLAT or IVF index offers every vector it holds; an HNSW index may
// offer fewer, so an answer from it can miss a match.
func (s *candidateSearch) run(ctx context.Context) (*vectorSearchOutcome, error) {
	count := s.index.Count()
	width := s.firstWidth(count)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hits, err := s.ask(ctx, width)
		if err != nil {
			return nil, err
		}
		results, more, err := s.accept(ctx, hits)
		if err != nil {
			return nil, err
		}
		if !more || len(hits) < width || int64(width) >= count {
			return &vectorSearchOutcome{results: results, candidates: len(hits)}, nil
		}
		width = s.clampWidth(width, searchWidenFactor, count)
	}
}

// firstWidth is how many candidates the first round asks for.
func (s *candidateSearch) firstWidth(count int64) int {
	if len(s.req.MetadataFilter) > 0 {
		return s.clampWidth(s.req.K, filteredSearchFactor, count)
	}
	width := s.clampWidth(s.req.K, 1, count)
	if s.exclude != nil && (count <= 0 || int64(width) < count) {
		width++
	}
	return width
}

// clampWidth is width times factor, at most count. An index that reports no
// vectors bounds nothing.
func (s *candidateSearch) clampWidth(width, factor int, count int64) int {
	if count > 0 && int64(width) >= count {
		return int(count)
	}
	if count > 0 {
		return int(min(count, int64(width)*int64(factor)))
	}
	if width > math.MaxInt32 {
		return width
	}
	return width * factor
}

// ask gets up to width nearest candidates, nearest first.
func (s *candidateSearch) ask(ctx context.Context, width int) ([]*interfaces.HNSWSearchResult, error) {
	var (
		hits []*interfaces.HNSWSearchResult
		err  error
	)
	switch searcher := s.index.(type) {
	case efSearcher:
		hits, err = searcher.SearchWithEf(s.req.QueryVector, width, s.req.EfSearch)
	case exactSearcher:
		hits, err = searcher.SearchExact(s.req.QueryVector, width, func(id uint64) ([]float32, error) {
			stored, err := s.load(ctx, id)
			if err != nil || stored == nil {
				return nil, err
			}
			return stored.Embedding, nil
		})
	default:
		hits, err = s.index.Search(s.req.QueryVector, width)
	}
	if err == nil || errors.Is(err, hnsw.ErrEmptyIndex) {
		return hits, err
	}
	if untrained, ok := errors.AsType[*VectorIndexUntrainedError](err); ok {
		return nil, untrained
	}
	return nil, &VectorOperationError{Op: "index search", Err: err}
}

// accept keeps the first K hits the request accepts. more is false when a
// wider round cannot add to the answer: it is full, or a hit fell below the
// score bound and every further one is farther away still, which
// matchMayFollowCutoff rules out for an index of codes.
func (s *candidateSearch) accept(ctx context.Context, hits []*interfaces.HNSWSearchResult) (results []*VectorSearchResult, more bool, err error) {
	results = make([]*VectorSearchResult, 0, min(len(hits), s.req.K))
	needsVector := s.req.IncludeVectors || s.req.IncludeMetadata || len(s.req.MetadataFilter) > 0
	for _, hit := range hits {
		score := similarityScore(s.metric, hit.Distance)
		if s.req.MinScore != nil && !(score >= *s.req.MinScore) {
			return results, s.matchMayFollowCutoff(), nil
		}
		if s.exclude != nil && hit.ID == *s.exclude {
			continue
		}
		result := &VectorSearchResult{ID: hit.ID, Score: score, Distance: hit.Distance, Rank: len(results) + 1}
		if needsVector {
			stored, err := s.load(ctx, hit.ID)
			if err != nil {
				return nil, false, err
			}
			if stored == nil || !s.fill(result, stored) {
				continue
			}
		}
		results = append(results, result)
		if len(results) == s.req.K {
			return results, false, nil
		}
	}
	return results, true, nil
}

// matchMayFollowCutoff reports whether a wider round can offer a match above
// the score bound after this one offered a hit below it. An index of codes
// orders only what it offered by exact distance, so a filtered search of one
// goes on until it has K matches or every vector.
func (s *candidateSearch) matchMayFollowCutoff() bool {
	coded, ok := s.index.(interface{ holdsCodes() bool })
	return ok && coded.holdsCodes() && len(s.req.MetadataFilter) > 0
}

// fill puts what the request asked for into result and reports whether the
// stored vector matches the request's filter.
func (s *candidateSearch) fill(result *VectorSearchResult, stored *vector.VectorValue) bool {
	metadata := convertFromStringMap(stored.Metadata)
	if !matchesMetadataFilter(metadata, s.req.MetadataFilter) {
		return false
	}
	if s.req.IncludeVectors {
		result.Vector = stored.Embedding
	}
	if s.req.IncludeMetadata {
		result.Metadata = metadata
	}
	return true
}

// load reads the stored vector id once per search. It is nil when the vector
// was deleted after the index offered it. Any other failed read fails the
// search: an answer without the vector would look complete.
func (s *candidateSearch) load(ctx context.Context, id uint64) (*vector.VectorValue, error) {
	if stored, ok := s.loaded[id]; ok {
		return stored, nil
	}
	stored, err := s.storage.GetVector(ctx, s.scoped, id)
	if err != nil {
		typed := vectorStorageError("read search candidate", s.req.Namespace, id, err)
		if _, ok := errors.AsType[*VectorNotFoundError](typed); !ok {
			return nil, typed
		}
		stored = nil
	}
	s.loaded[id] = stored
	return stored, nil
}
