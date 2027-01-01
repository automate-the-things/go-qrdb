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

package service

import (
	"context"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ivfpqMetrics are the distance metrics a namespace may be created with.
var ivfpqMetrics = []string{"L2", "COSINE", "DOT_PRODUCT", "MANHATTAN"}

// clusteredVectors returns count vectors of the given dimension around
// centres, drawn from a fixed seed. The centres have a standard deviation of 1
// in every dimension, the vectors one of spread around their centre.
func clusteredVectors(seed int64, count, dimension, centres int, spread float64) [][]float32 {
	rng := rand.New(rand.NewSource(seed))
	means := make([][]float32, centres)
	for c := range means {
		means[c] = make([]float32, dimension)
		for d := range means[c] {
			means[c][d] = float32(rng.NormFloat64())
		}
	}
	vectors := make([][]float32, count)
	for i := range vectors {
		vectors[i] = make([]float32, dimension)
		mean := means[rng.Intn(centres)]
		for d := range vectors[i] {
			vectors[i][d] = mean[d] + float32(spread*rng.NormFloat64())
		}
	}
	return vectors
}

func openVectorService(t *testing.T, storage vector.Storage) VectorService {
	t.Helper()
	svc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.(*vectorService).Close() })
	return svc
}

// fillNamespace creates a namespace and writes vectors to it, IDs from 1.
func fillNamespace(t *testing.T, svc VectorService, req CreateNamespaceRequest, vectors [][]float32) {
	t.Helper()
	ctx := context.Background()
	req.Dimension = uint32(len(vectors[0]))
	_, err := svc.CreateNamespace(ctx, &req)
	require.NoError(t, err)
	batch := make([]*VectorData, len(vectors))
	for i, vec := range vectors {
		batch[i] = &VectorData{ID: uint64(i + 1), Vector: vec}
	}
	for len(batch) > 0 {
		part := batch[:min(500, len(batch))]
		batch = batch[len(part):]
		_, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: req.Namespace, Vectors: part})
		require.NoError(t, err)
	}
}

func searchTop(t *testing.T, svc VectorService, namespace string, query []float32, k int) []*VectorSearchResult {
	t.Helper()
	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{Namespace: namespace, QueryVector: query, K: k})
	require.NoError(t, err)
	return resp.Results
}

func TestVectorIVFPQ_CreateSearchRebuild(t *testing.T) {
	ctx := context.Background()
	vectors := clusteredVectors(1, 90, 8, 6, 0.4)
	params := map[string]string{"num_centroids": "8", "default_nprobe": "8", "num_subvectors": "4", "num_bits": "4"}
	for _, metric := range ivfpqMetrics {
		t.Run(metric, func(t *testing.T) {
			storage := vector.NewMemoryVectorStorage()
			svc := openVectorService(t, storage)
			fillNamespace(t, svc, CreateNamespaceRequest{Namespace: "pq", DistanceMetric: metric, IndexType: "ivf_pq", IndexConfig: params}, vectors)
			fillNamespace(t, svc, CreateNamespaceRequest{Namespace: "flat", DistanceMetric: metric, IndexType: "flat"}, vectors)

			// Every list is probed, and they hold fewer vectors than a search
			// ranks exactly, so it finds what a full scan does.
			check := func(svc VectorService, when string) {
				t.Helper()
				for _, query := range vectors[:5] {
					want, got := searchTop(t, svc, "flat", query, 10), searchTop(t, svc, "pq", query, 10)
					require.Equal(t, resultIDs(want), resultIDs(got), when)
					for i := range want {
						assert.InDelta(t, want[i].Distance, got[i].Distance, 1e-5, when)
						assert.InDelta(t, want[i].Score, got[i].Score, 1e-5, when)
					}
				}
				stats, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: "pq"})
				require.NoError(t, err)
				assert.Equal(t, "IVF_PQ", stats.IndexType, when)
				assert.Equal(t, metric, stats.DistanceMetric, when)
				assert.Equal(t, uint64(len(vectors)), stats.VectorCount, when)
				assert.NotZero(t, stats.IndexSizeBytes, when)
				info, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "pq"})
				require.NoError(t, err)
				assert.Equal(t, "IVF_PQ", info.IndexType, when)
				assert.Equal(t, params, info.IndexConfig, when)
			}
			check(svc, "as written")

			rebuilt, err := svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "pq"})
			require.NoError(t, err)
			assert.Equal(t, uint64(len(vectors)), rebuilt.VectorsProcessed)
			check(svc, "after a rebuild")

			_, err = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "pq", IndexConfig: map[string]string{
				"num_centroids": "4", "default_nprobe": "4", "num_subvectors": "2", "num_bits": "5",
			}})
			require.NoError(t, err)
			check(svc, "after a rebuild with other parameters")

			check(openVectorService(t, storage), "after a restart")
		})
	}
}

func TestVectorIVFPQ_ExactVectorReturned(t *testing.T) {
	ctx := context.Background()
	vectors := clusteredVectors(2, 80, 8, 4, 0.4)
	svc := openVectorService(t, vector.NewMemoryVectorStorage())
	fillNamespace(t, svc, CreateNamespaceRequest{Namespace: "pq", IndexType: "ivf_pq", DistanceMetric: "COSINE", IndexConfig: map[string]string{
		"num_centroids": "2", "num_subvectors": "2", "num_bits": "1",
	}}, vectors)

	for i, want := range vectors {
		got, err := svc.GetVector(ctx, &GetVectorRequest{Namespace: "pq", ID: uint64(i + 1), IncludeVector: true})
		require.NoError(t, err)
		require.Equal(t, want, got.Vector, "vector %d as it was stored", i+1)
	}
	found, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "pq", QueryVector: vectors[6], K: 3, IncludeVectors: true})
	require.NoError(t, err)
	require.Equal(t, uint64(7), found.Results[0].ID)
	assert.InDelta(t, 0, found.Results[0].Distance, 1e-6)
	for _, result := range found.Results {
		assert.Equal(t, vectors[result.ID-1], result.Vector)
	}

	// A deleted vector is not found again.
	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "pq", ID: 7})
	require.NoError(t, err)
	assert.NotContains(t, resultIDs(searchTop(t, svc, "pq", vectors[6], 80)), uint64(7))
}

// Two tenants hold a namespace of one name and vectors of the same IDs. The
// stored vectors a search ranks its candidates by are the caller's own, and a
// tenant without the namespace is refused.
func TestVectorIVFPQ_TenantsAreIsolated(t *testing.T) {
	near := clusteredVectors(3, 40, 8, 4, 0.4)
	far := make([][]float32, len(near))
	for i, vec := range near {
		far[i] = make([]float32, len(vec))
		for d := range vec {
			far[i][d] = vec[d] + 100
		}
	}
	svc := openVectorService(t, vector.NewMemoryVectorStorage())
	owned := map[string][][]float32{"tenant-near": near, "tenant-far": far}
	for id, vectors := range owned {
		ctx := tenant.WithTenantID(context.Background(), id)
		_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
			Namespace: "pq", Dimension: 8, DistanceMetric: "L2", IndexType: "ivf_pq",
			IndexConfig: map[string]string{"num_centroids": "2", "num_subvectors": "2", "num_bits": "1"},
		})
		require.NoError(t, err)
		batch := make([]*VectorData, len(vectors))
		for i, vec := range vectors {
			batch[i] = &VectorData{ID: uint64(i + 1), Vector: vec}
		}
		_, err = svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "pq", Vectors: batch})
		require.NoError(t, err)
	}

	search := func(id string) (*SearchSimilarResponse, error) {
		return svc.SearchSimilar(tenant.WithTenantID(context.Background(), id), &SearchSimilarRequest{
			Namespace: "pq", QueryVector: near[6], K: 3, IncludeVectors: true,
		})
	}
	for id, vectors := range owned {
		found, err := search(id)
		require.NoError(t, err)
		require.Len(t, found.Results, 3)
		for _, result := range found.Results {
			assert.Equal(t, vectors[result.ID-1], result.Vector, id)
		}
		if id == "tenant-near" {
			assert.Equal(t, uint64(7), found.Results[0].ID)
			assert.InDelta(t, 0, found.Results[0].Distance, 1e-6)
		} else {
			assert.Greater(t, found.Results[0].Distance, float32(100), "ranked by another tenant's vectors")
		}
	}

	found, err := search("tenant-without")
	assert.Nil(t, found)
	assert.Equal(t, &NamespaceNotFoundError{Namespace: "pq"}, err)
}

// ivfpqDocumentedRecall is the recall at 10 docs/vectors/engineering.md states
// for an IVF_PQ namespace with the default parameters on the data set of
// TestVectorIVFPQ_RecallOnFixedSet. The two change together.
var ivfpqDocumentedRecall = map[string]float64{
	"L2":          0.90,
	"COSINE":      0.93,
	"DOT_PRODUCT": 0.92,
	"MANHATTAN":   0.86,
}

func TestVectorIVFPQ_RecallOnFixedSet(t *testing.T) {
	const stored, queries, k = 3000, 50, 10
	all := clusteredVectors(3, stored+queries, 32, 40, 1)
	vectors, asked := all[:stored], all[stored:]
	for _, metric := range ivfpqMetrics {
		t.Run(metric, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			svc := openVectorService(t, vector.NewMemoryVectorStorage())
			for name, indexType := range map[string]string{"pq": "ivf_pq", "ivf": "ivf_flat", "flat": "flat"} {
				fillNamespace(t, svc, CreateNamespaceRequest{Namespace: name, DistanceMetric: metric, IndexType: indexType}, vectors)
			}

			recall := func(namespace string) float64 {
				found := 0
				for _, query := range asked {
					exact := resultIDs(searchTop(t, svc, "flat", query, k))
					for _, id := range resultIDs(searchTop(t, svc, namespace, query, k)) {
						if slices.Contains(exact, id) {
							found++
						}
					}
				}
				return float64(found) / float64(queries*k)
			}
			measured := recall("pq")
			t.Logf("recall at %d: ivf_pq %.3f, ivf_flat %.3f", k, measured, recall("ivf"))
			assert.GreaterOrEqual(t, measured, ivfpqDocumentedRecall[metric])

			sizes := map[string]uint64{}
			for _, name := range []string{"pq", "ivf"} {
				stats, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: name})
				require.NoError(t, err)
				sizes[name] = stats.IndexSizeBytes
			}
			t.Logf("index bytes: %v", sizes)
			assert.Less(t, sizes["pq"], sizes["ivf"], "codes take less room than whole vectors")
		})
	}
}

func TestLiveIndexAdapter_SearchExactOnWholeVectors(t *testing.T) {
	index, err := newLiveNamespaceIndex(&vector.NamespaceInfo{Name: "ns", Dimension: 2}, liveIndexTypes["FLAT"], 0, nil)
	require.NoError(t, err)
	adapter := index.(*liveIndexAdapter)
	require.NoError(t, adapter.Insert(1, []float32{1, 1}))

	hits, err := adapter.SearchExact([]float32{1, 1}, 1, func(uint64) ([]float32, error) {
		t.Error("an index of whole vectors read the store")
		return nil, nil
	})
	require.NoError(t, err)
	assert.Equal(t, []*interfaces.HNSWSearchResult{{ID: 1, Distance: 0}}, hits)
	_, measured := adapter.indexBytes()
	assert.False(t, measured)
}

// A namespace that holds no vector is refused as one that holds too few is.
func TestVectorIVFPQ_SearchRefusedRightAfterCreate(t *testing.T) {
	ctx := context.Background()
	svc := openVectorService(t, vector.NewMemoryVectorStorage())
	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "pq", Dimension: 8, IndexType: "ivf_pq"})
	require.NoError(t, err)

	_, err = svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "pq", QueryVector: make([]float32, 8), K: 1})
	assert.Equal(t, "pq", requireErrorAs[*VectorIndexUntrainedError](t, err).Namespace)
}

// Codebooks and centroids stay when the last vector goes.
func TestVectorIVFPQ_StatsReportBytesWithoutVectors(t *testing.T) {
	ctx := context.Background()
	vectors := clusteredVectors(5, 40, 8, 2, 0.4)
	svc := openVectorService(t, vector.NewMemoryVectorStorage())
	fillNamespace(t, svc, CreateNamespaceRequest{Namespace: "pq", IndexType: "ivf_pq",
		IndexConfig: map[string]string{"num_centroids": "4", "num_bits": "4"}}, vectors)
	searchTop(t, svc, "pq", vectors[0], 1)
	for id := range vectors {
		_, err := svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "pq", ID: uint64(id + 1)})
		require.NoError(t, err)
	}

	stats, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: "pq"})
	require.NoError(t, err)
	// 4 centroids of 8 floats, and 16 codes of 8 floats.
	assert.Equal(t, uint64(4*8*4+16*8*4), stats.IndexSizeBytes)
	assert.GreaterOrEqual(t, stats.MemoryUsageBytes, stats.IndexSizeBytes)
}

func TestVectorIVFPQ_UntrainedSearchRefused(t *testing.T) {
	ctx := context.Background()
	vectors := clusteredVectors(4, 40, 8, 2, 0.4)
	svc := openVectorService(t, vector.NewMemoryVectorStorage())
	fillNamespace(t, svc, CreateNamespaceRequest{Namespace: "pq", IndexType: "ivf_pq"}, vectors)

	_, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "pq", QueryVector: vectors[0], K: 1})
	untrained := requireErrorAs[*VectorIndexUntrainedError](t, err)
	assert.Equal(t, "pq", untrained.Namespace)
	assert.Contains(t, untrained.Error(), "num_bits")
	stats, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: "pq"})
	require.NoError(t, err)
	assert.Equal(t, uint64(40), stats.VectorCount)
	assert.NotZero(t, stats.IndexSizeBytes)
}
