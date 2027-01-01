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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

func TestVectorIVFPQ_DimensionNotDivisibleRefused(t *testing.T) {
	ctx := context.Background()
	storage := vector.NewMemoryVectorStorage()
	svc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)

	for _, tc := range []struct {
		dimension uint32
		config    map[string]string
		key       string
	}{
		{10, nil, "num_subvectors"}, // the default of 8 subvectors
		{10, map[string]string{"num_subvectors": "3"}, "num_subvectors"},
		{8, map[string]string{"num_subvectors": "16"}, "num_subvectors"},
		{8, map[string]string{"num_centroids": "0"}, "num_centroids"},
		{8, map[string]string{"default_nprobe": "257"}, "default_nprobe"},
		{8, map[string]string{"num_bits": "9"}, "num_bits"},
		{8, map[string]string{"num_bits": "eight"}, "num_bits"},
	} {
		_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
			Namespace: "ns", Dimension: tc.dimension, IndexType: "IVF_PQ", IndexConfig: tc.config,
		})
		refused := requireErrorAs[*InvalidVectorError](t, err)
		assert.Contains(t, refused.Reason, tc.key, "dimension %d, %v", tc.dimension, tc.config)
	}
	stored, err := storage.ListNamespaces(ctx)
	require.NoError(t, err)
	assert.Empty(t, stored, "a refused namespace is not stored")

	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "ns", Dimension: 10, IndexType: "IVF_PQ", IndexConfig: map[string]string{"num_subvectors": "5"},
	})
	require.NoError(t, err)

	// A change of parameters is held to the same rule, over what is stored.
	bad := map[string]string{"num_subvectors": "4"}
	_, err = svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "ns", IndexConfig: bad})
	assert.Contains(t, requireErrorAs[*InvalidVectorError](t, err).Reason, "num_subvectors")
	_, err = svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "ns", IndexConfig: map[string]string{"num_centroids": "16"}})
	require.NoError(t, err)
	_, err = svc.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "ns", IndexConfig: map[string]string{"default_nprobe": "17"}})
	assert.Contains(t, requireErrorAs[*InvalidVectorError](t, err).Reason, "default_nprobe")
	_, err = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "ns", IndexConfig: bad})
	assert.Contains(t, requireErrorAs[*InvalidVectorError](t, err).Reason, "num_subvectors")

	info, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "ns"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"num_subvectors": "5", "num_centroids": "16"}, info.IndexConfig)
}

func TestVectorIVFPQ_ParametersOfOtherTypesNotChecked(t *testing.T) {
	config := map[string]string{"num_subvectors": "3", "num_bits": "99"}
	for _, indexType := range []string{"HNSW", "FLAT", "IVF", "LSH"} {
		info := &vector.NamespaceInfo{Name: "ns", Dimension: 10, IndexType: indexType}
		assert.NoError(t, validateIndexConfig(info, config), indexType)
	}
}

// fixedGates is a cluster whose active features are the ones it holds.
type fixedGates map[feature.Feature]bool

func (g fixedGates) FeatureEnabled(_ uint64, f feature.Feature) bool { return g[f] }

func TestVectorIVFPQ_RefusedUntilActive(t *testing.T) {
	ctx := context.Background()
	gates := fixedGates{featuregate.VectorData: true}
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger(), WithFeatureGates(gates))
	require.NoError(t, err)
	create := func(name, metric string) error {
		_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 8, IndexType: "ivf_pq", DistanceMetric: metric})
		return err
	}

	for _, metric := range []string{"L2", "COSINE", "DOT_PRODUCT", "MANHATTAN"} {
		waiting := requireErrorAs[*VectorMetricNotActiveError](t, create("ns", metric))
		assert.Equal(t, featuregate.VectorIVFPQ, waiting.Feature, metric)
		assert.Equal(t, "IVF_PQ", waiting.IndexType, metric)
	}
	listed, err := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	require.NoError(t, err)
	assert.Empty(t, listed.Namespaces)

	gates[featuregate.VectorIVFPQ] = true
	require.NoError(t, create("ns", "L2"))
	waiting := requireErrorAs[*VectorMetricNotActiveError](t, create("taxicab", "MANHATTAN"))
	assert.Equal(t, featuregate.VectorManhattan, waiting.Feature, "the metric waits for its own feature")
	gates[featuregate.VectorManhattan] = true
	require.NoError(t, create("taxicab", "MANHATTAN"))
}
