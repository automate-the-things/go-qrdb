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

package service

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// newOptionService returns a service over a two-dimensional namespace "opts"
// that holds vecs, whose metadata is {"kind": kinds[id]}.
func newOptionService(t *testing.T, info vector.NamespaceInfo, vecs map[uint64][]float32, kinds map[uint64]string) *vectorService {
	t.Helper()
	ctx := context.Background()
	storage := vector.NewMemoryVectorStorage()
	svc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.(*vectorService).Close() })

	info.Name = scopedNamespace(tenantid.System, "opts")
	require.NoError(t, storage.CreateNamespace(ctx, &info))
	for id, vec := range vecs {
		require.NoError(t, storage.UpsertVector(ctx, info.Name, &vector.VectorValue{
			ID: id, Embedding: vec, Metadata: map[string]string{"kind": kinds[id]},
		}))
	}
	return svc.(*vectorService)
}

func resultIDs(results []*VectorSearchResult) []uint64 {
	ids := make([]uint64, len(results))
	for i, r := range results {
		ids[i] = r.ID
	}
	return ids
}

// TestVectorSearch_ScoreAndMinScorePerMetric holds the one meaning of Score
// and min_score for each metric, on each kind of index, with bounds that are
// positive, zero and negative.
func TestVectorSearch_ScoreAndMinScorePerMetric(t *testing.T) {
	vecs := map[uint64][]float32{1: {1, 0}, 2: {0, 2}, 3: {-3, 0}}
	query := []float32{1, 0}
	cases := []struct {
		metric string
		scores map[uint64]float64 // the documented similarity
		bounds []struct {
			min  float32
			want []uint64
		}
	}{
		{"cosine", map[uint64]float64{1: 1, 2: 0, 3: -1}, []struct {
			min  float32
			want []uint64
		}{{0.8, []uint64{1}}, {0, []uint64{1, 2}}, {-1, []uint64{1, 2, 3}}}},
		{"dot_product", map[uint64]float64{1: 1, 2: 0, 3: -3}, []struct {
			min  float32
			want []uint64
		}{{1.5, []uint64{}}, {0.5, []uint64{1}}, {0, []uint64{1, 2}}, {-3, []uint64{1, 2, 3}}}},
		{"euclidean", map[uint64]float64{1: 1, 2: 1 / (1 + math.Sqrt(5)), 3: 0.2}, []struct {
			min  float32
			want []uint64
		}{{0.9, []uint64{1}}, {0.3, []uint64{1, 2}}, {0, []uint64{1, 2, 3}}, {-1, []uint64{1, 2, 3}}}},
		{"manhattan", map[uint64]float64{1: 1, 2: 0.25, 3: 0.2}, []struct {
			min  float32
			want []uint64
		}{{0.9, []uint64{1}}, {0.22, []uint64{1, 2}}, {0, []uint64{1, 2, 3}}}},
	}
	for _, tc := range cases {
		for _, indexType := range []string{"HNSW", "FLAT", "IVF", "IVF_PQ"} {
			t.Run(tc.metric+"/"+indexType, func(t *testing.T) {
				svc := newOptionService(t, vector.NamespaceInfo{
					Dimension: 2, DistanceMetric: tc.metric, IndexType: indexType,
					IndexConfig: map[string]string{"num_centroids": "1", "num_subvectors": "1", "num_bits": "1"},
				}, vecs, nil)
				ctx := context.Background()
				metric, err := parseDistanceMetric(tc.metric)
				require.NoError(t, err)

				all, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "opts", QueryVector: query, K: 3})
				require.NoError(t, err)
				require.Equal(t, []uint64{1, 2, 3}, resultIDs(all.Results), "best first, no bound")
				for i, r := range all.Results {
					assert.InDelta(t, tc.scores[r.ID], r.Score, 1e-5, "score of %d", r.ID)
					assert.InDelta(t, similarityScore(metric, r.Distance), r.Score, 1e-6)
					assert.Equal(t, i+1, r.Rank)
				}

				for _, b := range tc.bounds {
					similar, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "opts", QueryVector: query, K: 3, MinScore: &b.min})
					require.NoError(t, err)
					assert.Equal(t, b.want, resultIDs(similar.Results), "k-NN, min_score %v", b.min)

					hybrid, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: 3, MinScore: &b.min})
					require.NoError(t, err)
					assert.Equal(t, b.want, resultIDs(hybrid.Results), "hybrid, min_score %v", b.min)

					byID, err := svc.SearchByID(ctx, &SearchByIDRequest{Namespace: "opts", ID: 1, K: 3, MinScore: &b.min})
					require.NoError(t, err)
					assert.Equal(t, b.want, resultIDs(byID.Results), "by ID, min_score %v", b.min)
				}
			})
		}
	}
}

// TestVectorSearch_FilterReachesMatchesBehindNearerOnes puts the matching
// vectors behind far more than 2 x K nearer ones that do not match.
func TestVectorSearch_FilterReachesMatchesBehindNearerOnes(t *testing.T) {
	const others, matches, k = 200, 7, 5
	vecs, kinds := map[uint64][]float32{}, map[uint64]string{}
	for id := uint64(1); id <= others+matches; id++ {
		vecs[id], kinds[id] = []float32{float32(id), 0}, "other"
		if id > others {
			kinds[id] = "match"
		}
	}
	want := []uint64{201, 202, 203, 204, 205}
	filter := map[string]interface{}{"kind": "match"}
	for _, indexType := range []string{"FLAT", "IVF", "IVF_PQ", "HNSW"} {
		t.Run(indexType, func(t *testing.T) {
			svc := newOptionService(t, vector.NamespaceInfo{
				Dimension: 2, DistanceMetric: "L2", IndexType: indexType,
				IndexConfig: map[string]string{"num_centroids": "16", "num_subvectors": "2", "num_bits": "4"},
			}, vecs, kinds)
			ctx := context.Background()
			query := []float32{0, 0}

			hybrid, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: k, MetadataFilter: filter})
			require.NoError(t, err)
			assert.Equal(t, want, resultIDs(hybrid.Results))
			assert.Equal(t, k, hybrid.TotalFiltered)
			assert.Equal(t, others+matches, hybrid.TotalCandidates)
			assert.Equal(t, "match", hybrid.Results[0].Metadata["kind"])

			// The filter holds without the metadata being asked for.
			similar, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "opts", QueryVector: query, K: k, MetadataFilter: filter})
			require.NoError(t, err)
			assert.Equal(t, want, resultIDs(similar.Results))
			assert.Nil(t, similar.Results[0].Metadata)

			byID, err := svc.SearchByID(ctx, &SearchByIDRequest{Namespace: "opts", ID: 1, K: k, MetadataFilter: filter})
			require.NoError(t, err)
			assert.Equal(t, want, resultIDs(byID.Results))

			// Fewer matches than K: every vector was offered, so nothing was missed.
			few, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: 50, MetadataFilter: filter})
			require.NoError(t, err)
			assert.Len(t, few.Results, matches)
			assert.Equal(t, others+matches, few.TotalCandidates)

			// The bound ends the search: 201 is at distance 201.
			bound := float32(1.0 / 203.5)
			bounded, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: k, MetadataFilter: filter, MinScore: &bound})
			require.NoError(t, err)
			assert.Equal(t, []uint64{201, 202}, resultIDs(bounded.Results))
		})
	}
}

// TestVectorSearch_FilteredCodesSearchGoesOnPastTheBound has two codes. The
// match shares its code with far vectors, so every vector of the other code is
// offered before it, all of them below the score bound.
func TestVectorSearch_FilteredCodesSearchGoesOnPastTheBound(t *testing.T) {
	const each, match = 150, 1000
	vecs, kinds := map[uint64][]float32{match: {0, -1.6}}, map[uint64]string{match: "match"}
	for i := uint64(1); i <= each; i++ {
		jitter := float32(i) / (100 * each)
		// The index trains on the first vectors, so they take turns.
		vecs[2*i], kinds[2*i] = []float32{jitter, 5}, "other"
		vecs[2*i+1], kinds[2*i+1] = []float32{jitter, -8}, "other"
	}
	svc := newOptionService(t, vector.NamespaceInfo{
		Dimension: 2, DistanceMetric: "L2", IndexType: "IVF_PQ",
		IndexConfig: map[string]string{"num_centroids": "1", "num_subvectors": "1", "num_bits": "1"},
	}, vecs, kinds)
	bound := float32(0.3)
	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{Namespace: "opts", QueryVector: []float32{0, 0}, K: 1,
		MetadataFilter: map[string]interface{}{"kind": "match"}, MinScore: &bound})
	require.NoError(t, err)
	assert.Equal(t, []uint64{match}, resultIDs(resp.Results))
}

func TestVectorSearch_ExcludeSelfStillReturnsK(t *testing.T) {
	vecs := map[uint64][]float32{1: {1, 0}, 2: {2, 0}, 3: {3, 0}, 4: {4, 0}}
	svc := newOptionService(t, vector.NamespaceInfo{Dimension: 2, DistanceMetric: "L2", IndexType: "FLAT"}, vecs, nil)
	for k, want := range map[int][]uint64{1: {2}, 2: {2, 3}, 3: {2, 3, 4}, math.MaxInt: {2, 3, 4}} {
		resp, err := svc.SearchByID(context.Background(), &SearchByIDRequest{Namespace: "opts", ID: 1, K: k, ExcludeSelf: true})
		require.NoError(t, err)
		assert.Equal(t, want, resultIDs(resp.Results), "k %d", k)
		assert.Equal(t, 1, resp.Results[0].Rank)

		resp, err = svc.SearchByID(context.Background(), &SearchByIDRequest{Namespace: "opts", ID: 1, K: k, ExcludeSelf: true,
			MetadataFilter: map[string]interface{}{"kind": ""}})
		require.NoError(t, err)
		assert.Equal(t, want, resultIDs(resp.Results), "filtered, k %d", k)
	}
}

// TestVectorSearch_EfSearchHoldsForOneRequest runs searches with a wide and
// with the namespace's narrow width side by side: each finds what it finds
// alone.
func TestVectorSearch_EfSearchHoldsForOneRequest(t *testing.T) {
	const count, queries, k = 800, 20, 5
	rng := rand.New(rand.NewSource(7))
	random := func() []float32 {
		vec := make([]float32, 16)
		for i := range vec {
			vec[i] = float32(rng.NormFloat64())
		}
		return vec
	}
	vecs := make(map[uint64][]float32, count)
	for id := uint64(1); id <= count; id++ {
		vecs[id] = random()
	}
	asked := make([][]float32, queries)
	for i := range asked {
		asked[i] = random()
	}
	build := func(indexType string) *vectorService {
		return newOptionService(t, vector.NamespaceInfo{
			Dimension: 16, DistanceMetric: "L2", IndexType: indexType,
			IndexConfig: map[string]string{"m": "4", "ef_construction": "40", "ef_search": "1"},
		}, vecs, nil)
	}
	ctx := context.Background()
	search := func(svc *vectorService, i, ef int) []uint64 {
		resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "opts", QueryVector: asked[i], K: k, EfSearch: ef})
		if !assert.NoError(t, err) {
			return nil
		}
		return resultIDs(resp.Results)
	}
	flat, graph := build("FLAT"), build("HNSW")

	narrow, wide := make([][]uint64, queries), make([][]uint64, queries)
	narrowHits, wideHits := 0, 0
	for i := range asked {
		exact := search(flat, i, 0)
		require.Equal(t, exact, search(flat, i, 1), "a flat index ignores ef_search")
		narrow[i], wide[i] = search(graph, i, 0), search(graph, i, count)
		for _, id := range exact {
			if slices.Contains(narrow[i], id) {
				narrowHits++
			}
			if slices.Contains(wide[i], id) {
				wideHits++
			}
		}
	}
	require.Greater(t, wideHits, narrowHits, "a wider search finds more of the true neighbours")

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range asked {
				assert.Equal(t, narrow[i], search(graph, i, 0), "narrow beside wide")
			}
		})
		wg.Go(func() {
			for i := range asked {
				assert.Equal(t, wide[i], search(graph, i, count), "wide beside narrow")
			}
		})
	}
	wg.Wait()
}

func TestVectorSearch_RefusesOptionsItCannotHonour(t *testing.T) {
	svc := newOptionService(t, vector.NamespaceInfo{Dimension: 2, DistanceMetric: "L2", IndexType: "FLAT"},
		map[uint64][]float32{1: {1, 0}}, nil)
	ctx := context.Background()
	query, nan := []float32{1, 0}, float32(math.NaN())
	calls := map[string]func() error{
		"k-NN, negative ef_search": func() error {
			_, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "opts", QueryVector: query, K: 1, EfSearch: -1})
			return err
		},
		"k-NN, min_score not a number": func() error {
			_, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "opts", QueryVector: query, K: 1, MinScore: &nan})
			return err
		},
		"by ID, negative ef_search": func() error {
			_, err := svc.SearchByID(ctx, &SearchByIDRequest{Namespace: "opts", ID: 1, K: 1, EfSearch: -1})
			return err
		},
		"hybrid, OR": func() error {
			_, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: 1, FilterOperator: "OR"})
			return err
		},
		"hybrid, reranking": func() error {
			_, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: 1, RerankingAlgorithm: "weighted"})
			return err
		},
		"hybrid, no request": func() error {
			_, err := svc.HybridSearch(ctx, nil)
			return err
		},
		"metadata, OR": func() error {
			_, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{Namespace: "opts", FilterOperator: "OR"})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var invalid *InvalidVectorError
			require.ErrorAs(t, call(), &invalid)
		})
	}
	resp, err := svc.HybridSearch(ctx, &HybridSearchRequest{Namespace: "opts", QueryVector: query, K: 1, FilterOperator: "and"})
	require.NoError(t, err)
	assert.Len(t, resp.Results, 1)
}

// failingReads is a store whose vector reads fail.
type failingReads struct {
	*vector.MemoryVectorStorage
	err error
}

func (s *failingReads) GetVector(context.Context, string, uint64) (*vector.VectorValue, error) {
	return nil, s.err
}

// TestVectorSearch_UnreadableCandidate holds that a candidate the store
// cannot read fails the search, and one deleted meanwhile is left out.
func TestVectorSearch_UnreadableCandidate(t *testing.T) {
	svc := newOptionService(t, vector.NamespaceInfo{Dimension: 2, DistanceMetric: "L2", IndexType: "FLAT"},
		map[uint64][]float32{1: {1, 0}, 2: {2, 0}}, nil)
	ctx := context.Background()
	req := &SearchSimilarRequest{Namespace: "opts", QueryVector: []float32{1, 0}, K: 2, IncludeMetadata: true}
	_, err := svc.SearchSimilar(ctx, req)
	require.NoError(t, err)

	reads := &failingReads{MemoryVectorStorage: svc.storage.(*vector.MemoryVectorStorage), err: errors.New("unreadable")}
	svc.storage = reads
	_, err = svc.SearchSimilar(ctx, req)
	var failed *VectorOperationError
	require.ErrorAs(t, err, &failed)

	reads.err = vector.ErrVectorNotFound
	resp, err := svc.SearchSimilar(ctx, req)
	require.NoError(t, err)
	assert.Empty(t, resp.Results)
}

func TestVectorSearch_CancelledContext(t *testing.T) {
	svc := newOptionService(t, vector.NamespaceInfo{Dimension: 2, DistanceMetric: "L2", IndexType: "FLAT"},
		map[uint64][]float32{1: {1, 0}}, nil)
	req := &SearchSimilarRequest{Namespace: "opts", QueryVector: []float32{1, 0}, K: 1}
	_, err := svc.SearchSimilar(context.Background(), req)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = svc.SearchSimilar(ctx, req)
	require.ErrorIs(t, err, context.Canceled)
}

// TestVectorSearch_HNSWShortAnswerShowsItsLimit holds the sign of an answer
// that may have missed a match: fewer than K results and fewer candidates
// than the namespace holds vectors.
func TestVectorSearch_HNSWShortAnswerShowsItsLimit(t *testing.T) {
	index := &searchMockHNSWIndex{
		countFn: func() int64 { return 100 },
		searchFn: func(_ []float32, k int) ([]*interfaces.HNSWSearchResult, error) {
			// A graph from which only three vectors can be reached.
			hits := []*interfaces.HNSWSearchResult{{ID: 1, Distance: 1}, {ID: 2, Distance: 2}, {ID: 3, Distance: 3}}
			return hits[:min(k, len(hits))], nil
		},
	}
	svc, _ := newSearchTestService(t, "limit", 2, index)
	resp, err := svc.HybridSearch(context.Background(), &HybridSearchRequest{Namespace: "limit", QueryVector: []float32{1, 0}, K: 5,
		MetadataFilter: map[string]interface{}{"kind": "match"}})
	require.NoError(t, err)
	assert.Empty(t, resp.Results)
	assert.Equal(t, 3, resp.TotalCandidates)
}
