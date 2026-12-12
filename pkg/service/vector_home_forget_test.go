// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// cachedHomeIndex reports whether svc still holds a cached index or a home
// generation (which references the built index) for scoped.
func cachedHomeIndex(t *testing.T, svc VectorService, scoped string) (index, gen bool) {
	t.Helper()
	v, ok := svc.(*vectorService)
	require.True(t, ok, "svc is %T, want *vectorService", svc)
	v.indexMu.RLock()
	defer v.indexMu.RUnlock()
	_, index = v.hnswIndexes[scoped]
	_, gen = v.homeGens[scoped]
	return index, gen
}

// TestVectorHome_DeleteNamespaceReleasesTheSearchedIndex: a home-backed
// namespace that was searched (so this node built and cached its index) and
// then deleted leaves nothing cached: neither the index nor the home
// generation, which holds the same built graph.
func TestVectorHome_DeleteNamespaceReleasesTheSearchedIndex(t *testing.T) {
	homes := newFakeVectorHomes()
	nodeA, _ := newHomedVectorService(t, homes)
	nodeB, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	scoped := scopedNamespace("acme", "docs")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	search := &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1}
	for name, node := range map[string]VectorService{"A": nodeA, "B": nodeB} {
		res, err := node.SearchSimilar(ctx, search)
		require.NoError(t, err)
		require.Len(t, res.Results, 1)
		index, gen := cachedHomeIndex(t, node, scoped)
		require.True(t, index && gen, "node %s caches the index it searched", name)
	}

	_, err = nodeA.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	require.NoError(t, err)
	index, gen := cachedHomeIndex(t, nodeA, scoped)
	require.False(t, index, "node A keeps the deleted namespace's index")
	require.False(t, gen, "node A keeps the deleted namespace's home generation and its index")
}

func TestVectorHome_RebuildIndexKeepsItsConfigAndGeneration(t *testing.T) {
	svc, _ := newHomedVectorService(t, newFakeVectorHomes())
	ctx := tenant.WithTenantID(context.Background(), "acme")
	scoped := scopedNamespace("acme", "docs")

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	config := map[string]string{"ef_search": "77"}
	_, err = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "docs", IndexConfig: config})
	require.NoError(t, err)

	info, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.Equal(t, "77", info.IndexConfig["ef_search"], "the requested index config is persisted for the home namespace")

	v := svc.(*vectorService)
	v.indexMu.RLock()
	rebuilt := v.hnswIndexes[scoped]
	seen, known := v.homeGens[scoped]
	v.indexMu.RUnlock()
	require.True(t, known, "the rebuilt index is published with its home generation")
	require.True(t, rebuilt != nil && seen.index == rebuilt, "the generation names the rebuilt index")

	res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	v.indexMu.RLock()
	searched := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()
	require.True(t, searched == rebuilt, "the search reuses the rebuilt index rather than reconstructing it")
}

// TestVectorHome_RefusedRebuildConfigIsNotPersisted is #1576 Codex P1: a
// home-backed rebuild whose merged index config the index refuses (m=0)
// fails without persisting that config, so a node with no cached index,
// which builds from the stored config, still serves searches.
func TestVectorHome_RefusedRebuildConfigIsNotPersisted(t *testing.T) {
	homes := newFakeVectorHomes()
	svc, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	_, err = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "docs", IndexConfig: map[string]string{"m": "0"}})
	require.Error(t, err, "a rebuild with an index config the index refuses fails")

	info, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.NotEqual(t, "0", info.IndexConfig["m"], "the refused config is not persisted")

	fresh, _ := newHomedVectorService(t, homes)
	res, err := fresh.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
	require.NoError(t, err, "a fresh node builds its index from the stored config")
	require.Len(t, res.Results, 1)
}

// TestVectorHome_ConfigUpdateInvalidatesOtherNodesCachedIndex is #1576
// Codex P1: an index-config update through one node advances the home
// generation, so another node whose cached index predates it rebuilds
// from the new config instead of serving the old index indefinitely.
func TestVectorHome_ConfigUpdateInvalidatesOtherNodesCachedIndex(t *testing.T) {
	homes := newFakeVectorHomes()
	a, _ := newHomedVectorService(t, homes)
	b, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	scoped := scopedNamespace("acme", "docs")

	_, err := a.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = a.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	search := func(svc VectorService) {
		t.Helper()
		res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
		require.NoError(t, err)
		require.Len(t, res.Results, 1)
	}
	cachedGen := func(svc VectorService) (any, uint64) {
		v := svc.(*vectorService)
		v.indexMu.RLock()
		defer v.indexMu.RUnlock()
		return v.hnswIndexes[scoped], v.homeGens[scoped].ver.Generation
	}
	search(a)
	search(b)
	warmed, warmedGen := cachedGen(b)
	require.NotNil(t, warmed)

	_, err = a.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs", IndexConfig: map[string]string{"ef_search": "77"}})
	require.NoError(t, err)

	search(b)
	rebuilt, rebuiltGen := cachedGen(b)
	require.Greater(t, rebuiltGen, warmedGen, "the config update advanced the home generation")
	require.True(t, rebuilt != warmed, "the other node rebuilt its cached index after the config update")
}
