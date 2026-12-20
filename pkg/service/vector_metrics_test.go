// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build qrdb_vector

package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	pkgmetrics "github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
)

// isolatedRegistry installs a fresh Prometheus registry for the duration of
// the calling test, then restores the previous one. This prevents metric
// registration conflicts across tests and ensures each test sees only the
// gauges it creates.
func isolatedRegistry(t *testing.T) *prometheus.Registry {
	t.Helper()
	reg := prometheus.NewRegistry()
	pkgmetrics.SetRegistry(reg)
	t.Cleanup(func() {
		pkgmetrics.SetRegistry(prometheus.NewRegistry())
	})
	return reg
}

// gatherGaugeVec gathers all metric families from reg and returns the
// MetricFamily for the given fully-qualified metric name, or nil if absent.
func gatherGaugeVec(t *testing.T, reg *prometheus.Registry, name string) *dto.MetricFamily {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == name {
			return mf
		}
	}
	return nil
}

// labelValue returns the value of a named label from a dto.Metric, or "" if absent.
func labelValue(m *dto.Metric, name string) string {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue()
		}
	}
	return ""
}

// containsControlBytes returns true when s contains any byte below 0x20.
func containsControlBytes(s string) bool {
	for _, b := range []byte(s) {
		if b < 0x20 {
			return true
		}
	}
	return false
}

// TestVectorMetrics_NoNamespaceNameInLabels verifies that a /metrics scrape
// after vector writes in named namespaces shows no qrdb_vector_* label named
// "namespace" and no label value carrying a tenant's namespace name
// (strict-tenant-isolation phase 10).
func TestVectorMetrics_NoNamespaceNameInLabels(t *testing.T) {
	reg := isolatedRegistry(t)

	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc)

	ctx := tenant.WithTenantID(context.Background(), "acme")
	names := []string{"embeddings", "secret-project"}
	for i, name := range names {
		_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2})
		require.NoError(t, err)
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: name,
			ID:        uint64(i + 1),
			Vector:    []float32{1.0, 2.0},
		})
		require.NoError(t, err)
	}

	mfs, err := reg.Gather()
	require.NoError(t, err)
	seen := 0
	for _, mf := range mfs {
		if !strings.HasPrefix(mf.GetName(), "qrdb_vector_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			seen++
			for _, lp := range m.GetLabel() {
				assert.NotEqual(t, "namespace", lp.GetName(), "%s must not carry a namespace label", mf.GetName())
				for _, name := range names {
					assert.NotContains(t, lp.GetValue(), name,
						"%s label %s leaks the tenant's namespace name", mf.GetName(), lp.GetName())
				}
			}
		}
	}
	require.NotZero(t, seen, "qrdb_vector_* series must be present")
}

// TestVectorCountMetric_AggregatesPerTenant verifies that the vector count of
// every namespace a tenant owns lands in one series labelled only by tenant ID.
func TestVectorCountMetric_AggregatesPerTenant(t *testing.T) {
	reg := isolatedRegistry(t)

	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc)

	ctx := tenant.WithTenantID(context.Background(), "tenant-x")
	for i, name := range []string{"vecs-a", "vecs-b"} {
		_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2})
		require.NoError(t, err)
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: name,
			ID:        uint64(i + 1),
			Vector:    []float32{1.0, 2.0},
		})
		require.NoError(t, err)
	}

	mf := gatherGaugeVec(t, reg, "qrdb_vector_vector_count")
	require.NotNil(t, mf)
	require.Len(t, mf.GetMetric(), 1, "one series per tenant, not per namespace")

	m := mf.GetMetric()[0]
	require.Len(t, m.GetLabel(), 1)
	assert.Equal(t, "tenant-x", labelValue(m, "tenant"))
	assert.False(t, containsControlBytes(labelValue(m, "tenant")))
	assert.Equal(t, float64(2), m.GetGauge().GetValue(), "the tenant total sums its namespaces")
}

// indexSizeOf returns the IndexSizeBytes GetIndexStats reports for a
// namespace of the tenant in ctx: the same estimate the gauge carries.
func indexSizeOf(t *testing.T, svc VectorService, ctx context.Context, name string) float64 {
	t.Helper()
	stats, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: name})
	require.NoError(t, err)
	return float64(stats.IndexSizeBytes)
}

// tenantGauge returns the value of the single series of a tenant-labelled
// gauge, failing unless exactly one series exists.
func tenantGauge(t *testing.T, reg *prometheus.Registry, name, tenantID string) float64 {
	t.Helper()
	mf := gatherGaugeVec(t, reg, name)
	require.NotNil(t, mf, "%s has no series", name)
	require.Len(t, mf.GetMetric(), 1, "one series per tenant, not per namespace")
	m := mf.GetMetric()[0]
	require.Len(t, m.GetLabel(), 1)
	require.Equal(t, tenantID, labelValue(m, "tenant"))
	return m.GetGauge().GetValue()
}

func TestIndexSizeBytesMetric_SumsTenantNamespaces(t *testing.T) {
	reg := isolatedRegistry(t)

	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc)

	ctx := tenant.WithTenantID(context.Background(), "tenant-x")
	names := []string{"size-a", "size-b"}
	for i, name := range names {
		_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 4})
		require.NoError(t, err)
		for j := 0; j <= i+1; j++ {
			_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
				Namespace: name,
				ID:        uint64(j + 1),
				Vector:    []float32{float32(j), 1, 2, 3},
			})
			require.NoError(t, err)
		}
	}
	_, err = svc.BatchUpsert(ctx, &BatchUpsertRequest{
		Namespace: "size-b",
		Vectors: []*VectorData{
			{ID: 10, Vector: []float32{4, 5, 6, 7}},
			{ID: 11, Vector: []float32{5, 6, 7, 8}},
		},
	})
	require.NoError(t, err)
	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "size-a", ID: 1})
	require.NoError(t, err)

	sizeA := indexSizeOf(t, svc, ctx, "size-a")
	sizeB := indexSizeOf(t, svc, ctx, "size-b")
	require.Positive(t, sizeA)
	require.Positive(t, sizeB)
	assert.Equal(t, sizeA+sizeB,
		tenantGauge(t, reg, "qrdb_vector_index_size_bytes", "tenant-x"),
		"the tenant series sums both namespaces' index estimates")

	_, err = svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "size-a"})
	require.NoError(t, err)
	assert.Equal(t, sizeB,
		tenantGauge(t, reg, "qrdb_vector_index_size_bytes", "tenant-x"),
		"deleting a namespace drops its share")
}

// TestVectorCountMetric_NamespaceDeleteSubtractsItsVectors checks that
// deleting a namespace holding N vectors lowers its tenant's vector_count
// by exactly N, leaving the other namespace's share, both when storage
// reports the live count and when its stored record count is stale (a
// count the storage does not maintain): the gauge subtracts the share it
// tracked for the namespace, not the storage record.
func TestVectorCountMetric_NamespaceDeleteSubtractsItsVectors(t *testing.T) {
	for _, tc := range []struct {
		name      string
		staleInfo bool
	}{
		{name: "live stored count"},
		{name: "stale stored count", staleInfo: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := isolatedRegistry(t)

			storage := newMockVectorStorage()
			if tc.staleInfo {
				storage.getNamespaceInfoFn = func(_ context.Context, namespace string) (*vector.NamespaceInfo, error) {
					storage.mu.RLock()
					defer storage.mu.RUnlock()
					data, ok := storage.namespaces[namespace]
					if !ok {
						return nil, vector.ErrNamespaceNotFound
					}
					info := *data.info
					info.VectorCount = 0
					return &info, nil
				}
			}
			svc, err := NewVectorService(storage, newMockLogger())
			require.NoError(t, err)
			attachPrefixHomes(t, svc)

			ctx := tenant.WithTenantID(context.Background(), "tenant-d")
			counts := map[string]int{"del-a": 3, "del-b": 2}
			for _, name := range []string{"del-a", "del-b"} {
				_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2})
				require.NoError(t, err)
				for j := 0; j < counts[name]; j++ {
					_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
						Namespace: name,
						ID:        uint64(j + 1),
						Vector:    []float32{float32(j), 1},
					})
					require.NoError(t, err)
				}
			}
			require.Equal(t, float64(5), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-d"))

			_, err = svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "del-a"})
			require.NoError(t, err)
			assert.Equal(t, float64(2), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-d"),
				"deleting a namespace of 3 vectors lowers the tenant total by exactly 3")
		})
	}
}

// TestVectorCountMetric_CountsStoredVectorsExactly: the tenant's
// vector_count series equals the number of vectors stored, across a
// re-upsert of a stored id, a batch holding a stored id and a duplicate id,
// and deletes of a stored and a missing id.
func TestVectorCountMetric_CountsStoredVectorsExactly(t *testing.T) {
	reg := isolatedRegistry(t)
	storage := newMockVectorStorage()
	svc, err := NewVectorService(storage, newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc)

	ctx := tenant.WithTenantID(context.Background(), "tenant-r")
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "reup", Dimension: 2})
	require.NoError(t, err)

	stored := func() float64 {
		t.Helper()
		storage.mu.RLock()
		defer storage.mu.RUnlock()
		return float64(len(storage.vectors[scopedFromContext(ctx, "reup")]))
	}
	gauge := func() float64 {
		t.Helper()
		return tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-r")
	}

	for i := 0; i < 2; i++ {
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "reup", ID: 1, Vector: []float32{1, float32(i)}})
		require.NoError(t, err)
	}
	require.Equal(t, float64(1), stored())
	assert.Equal(t, stored(), gauge(), "a re-upsert of a stored id does not count again")

	_, err = svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "reup", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{1, 2}},
		{ID: 2, Vector: []float32{2, 2}},
		{ID: 2, Vector: []float32{2, 3}},
		{ID: 3, Vector: []float32{3, 3}},
	}})
	require.NoError(t, err)
	require.Equal(t, float64(3), stored())
	assert.Equal(t, stored(), gauge(), "a batch counts only ids not stored before, each once")

	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "reup", ID: 2})
	require.NoError(t, err)
	_, _ = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "reup", ID: 99})
	require.Equal(t, float64(2), stored())
	assert.Equal(t, stored(), gauge(), "a delete subtracts only an id that was stored")

	_, err = svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{Namespace: "reup", IDs: []uint64{1, 1, 77}})
	require.NoError(t, err)
	require.Equal(t, float64(1), stored())
	assert.Equal(t, stored(), gauge(), "a batch delete subtracts each stored id once")
}

// TestVectorCountMetric_RestartSeedsTheStoredCount reopens the on-disk store
// after re-upserts, a duplicate batch id and a delete of a missing id: the
// gauge the new service seeds at startup equals the vectors stored.
func TestVectorCountMetric_RestartSeedsTheStoredCount(t *testing.T) {
	dir := t.TempDir()
	ctx := tenant.WithTenantID(context.Background(), "tenant-s")

	isolatedRegistry(t)
	store1 := newRestartVectorStorage(t, dir)
	svc1, err := NewVectorService(store1, newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc1)
	_, err = svc1.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "seed", Dimension: 2})
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		_, err = svc1.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "seed", ID: 1, Vector: []float32{1, float32(i)}})
		require.NoError(t, err)
	}
	_, err = svc1.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "seed", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{1, 2}},
		{ID: 2, Vector: []float32{2, 2}},
		{ID: 2, Vector: []float32{2, 3}},
	}})
	require.NoError(t, err)
	_, _ = svc1.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "seed", ID: 99})
	require.NoError(t, store1.Close())

	reg := isolatedRegistry(t)
	store2 := newRestartVectorStorage(t, dir)
	defer func() { _ = store2.Close() }()
	_, err = NewVectorService(store2, newMockLogger())
	require.NoError(t, err)

	stats, err := store2.GetStats(context.Background(), scopedFromContext(ctx, "seed"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), stats.Count)
	assert.Equal(t, float64(stats.Count), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-s"),
		"the gauge seeded after a restart equals the stored vector count")
}

// TestVectorCountMetric_CloseReopenSameRegistry closes and reopens a vector
// service on the same storage inside one process and one registry: the
// process-wide tenant gauges must carry each stored vector and index byte
// once, so a closed service takes its contributions away and a reopened
// one seeds them again, never doubling them.
func TestVectorCountMetric_CloseReopenSameRegistry(t *testing.T) {
	const tenantID = "tenant-r"
	ctx := tenant.WithTenantID(context.Background(), tenantID)

	reg := isolatedRegistry(t)
	store := newRestartVectorStorage(t, t.TempDir())
	defer func() { _ = store.Close() }()

	svc, err := NewVectorService(store, newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc)
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "reopen", Dimension: 2})
	require.NoError(t, err)
	const n = 5
	for i := 0; i < n; i++ {
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: "reopen", ID: uint64(i + 1), Vector: []float32{float32(i), 1},
		})
		require.NoError(t, err)
	}

	wantCount := tenantGauge(t, reg, "qrdb_vector_vector_count", tenantID)
	wantBytes := tenantGauge(t, reg, "qrdb_vector_index_size_bytes", tenantID)
	require.Equal(t, float64(n), wantCount)

	for round := 0; round < 2; round++ {
		require.NoError(t, svc.(*vectorService).Close())
		assert.Equal(t, 0.0, tenantGauge(t, reg, "qrdb_vector_vector_count", tenantID),
			"round %d: a closed service holds no vector count", round)
		assert.Equal(t, 0.0, tenantGauge(t, reg, "qrdb_vector_index_size_bytes", tenantID),
			"round %d: a closed service holds no index bytes", round)

		svc, err = NewVectorService(store, newMockLogger())
		require.NoError(t, err)
		attachPrefixHomes(t, svc)
		assert.Equal(t, wantCount, tenantGauge(t, reg, "qrdb_vector_vector_count", tenantID),
			"round %d: a reopened service counts each stored vector once", round)
		assert.Equal(t, wantBytes, tenantGauge(t, reg, "qrdb_vector_index_size_bytes", tenantID),
			"round %d: a reopened service counts its index bytes once", round)
	}

	require.NoError(t, svc.(*vectorService).Close())
	require.NoError(t, svc.(*vectorService).Close())
	assert.Equal(t, 0.0, tenantGauge(t, reg, "qrdb_vector_vector_count", tenantID),
		"a repeated Close does not take the contributions away twice")
	assert.Equal(t, 0.0, tenantGauge(t, reg, "qrdb_vector_index_size_bytes", tenantID),
		"a repeated Close does not take the index bytes away twice")
}

// TestVectorCountMetric_SystemTenantLabel verifies that namespaces created
// without an explicit tenant (pooling into system) carry tenant="system" in
// the gauge label — not an empty string or \x1f.
func TestVectorCountMetric_SystemTenantLabel(t *testing.T) {
	reg := isolatedRegistry(t)

	storage := newMockVectorStorage()
	logger := newMockLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// context.Background() has no tenant — resolves to system.
	_, err = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "global",
		Dimension: 3,
	})
	require.NoError(t, err)

	mf := gatherGaugeVec(t, reg, "qrdb_vector_vector_count")
	require.NotNil(t, mf)
	require.NotEmpty(t, mf.GetMetric())

	m := mf.GetMetric()[0]
	ten := labelValue(m, "tenant")

	assert.Empty(t, labelValue(m, "namespace"), "no namespace label")
	assert.Equal(t, tenantid.System, ten, "system tenant must appear as its canonical ID, not empty string")
	assert.False(t, containsControlBytes(ten))
}

// TestTenantMetricLabels_TenantOnly verifies that tenantMetricLabels returns
// only the control-byte-free tenant ID, never the namespace name.
func TestTenantMetricLabels_TenantOnly(t *testing.T) {
	cases := []struct {
		physical   string
		wantTenant string
	}{
		{"alice\x1fembeddings", "alice"},
		{"\x1fglobal", tenantid.System},
		{"tenant-b\x1fmy-vecs", "tenant-b"},
		// Legacy unscoped name (no separator) falls through to system.
		{"legacy-ns", tenantid.System},
	}

	for _, tc := range cases {
		labels := tenantMetricLabels(tc.physical)
		assert.Len(t, labels, 1, "physical=%q", tc.physical)
		assert.Equal(t, tc.wantTenant, labels["tenant"], "physical=%q", tc.physical)
		assert.False(t, containsControlBytes(labels["tenant"]), "tenant must be control-byte-free for physical=%q", tc.physical)
	}
}

// TestVectorCountMetric_HomeBackedRestartSeedsTheStoredCount: after a
// restart, a namespace in a tenant home counts its stored vectors, so
// deleting one of two reports 1, and the lazily rebuilt home index sets
// the index-size gauge.
func TestVectorCountMetric_HomeBackedRestartSeedsTheStoredCount(t *testing.T) {
	homes := newFakeVectorHomes()
	ctx := tenant.WithTenantID(context.Background(), "acme")
	ns := tenant.ComposeNamespace("acme", tenant.DefaultDatabase) + "docs"

	isolatedRegistry(t)
	svc1, _ := newHomedVectorService(t, homes)
	_, err := svc1.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: ns, Dimension: 2})
	require.NoError(t, err)
	for id := uint64(1); id <= 2; id++ {
		_, err = svc1.UpsertVector(ctx, &UpsertVectorRequest{Namespace: ns, ID: id, Vector: []float32{1, float32(id)}})
		require.NoError(t, err)
	}
	require.NotEmpty(t, vectorHomeKeys(t, homes.home("acme")), "the vectors must be in acme's home")

	reg := isolatedRegistry(t)
	svc2, _ := newHomedVectorService(t, homes)
	_, err = svc2.DeleteVector(ctx, &DeleteVectorRequest{Namespace: ns, ID: 1})
	require.NoError(t, err)
	assert.Equal(t, 1.0, tenantGauge(t, reg, "qrdb_vector_vector_count", "acme"),
		"the restarted home namespace counts its stored vectors")

	_, err = svc2.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: ns, QueryVector: []float32{1, 0}, K: 1})
	require.NoError(t, err)
	assert.Greater(t, tenantGauge(t, reg, "qrdb_vector_index_size_bytes", "acme"), 0.0,
		"the rebuilt home index sets the index-size gauge")
}

// TestVectorCountMetric_FailedHomeSeedIsRetried is the Codex P2 at
// vector_home.go:97: a home store whose metric seed failed when it was
// opened (and cached) is seeded on a later access.
func TestVectorCountMetric_FailedHomeSeedIsRetried(t *testing.T) {
	fh := &failingHome{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	ns := tenant.ComposeNamespace("acme", tenant.DefaultDatabase) + "docs"

	isolatedRegistry(t)
	svc1, _ := newHomedVectorService(t, sharedHome{kv: fh})
	_, err := svc1.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: ns, Dimension: 2})
	require.NoError(t, err)
	for id := uint64(1); id <= 2; id++ {
		_, err = svc1.UpsertVector(ctx, &UpsertVectorRequest{Namespace: ns, ID: id, Vector: []float32{1, float32(id)}})
		require.NoError(t, err)
	}

	reg := isolatedRegistry(t)
	svc2, _ := newHomedVectorService(t, sharedHome{kv: fh})
	fh.arm("", tenantVectorHomePrefix+"ns/")
	_, err = svc2.GetVector(ctx, &GetVectorRequest{Namespace: ns, ID: 1})
	require.NoError(t, err, "a failed seed does not fail the read")

	fh.arm("", "")
	_, err = svc2.GetVector(ctx, &GetVectorRequest{Namespace: ns, ID: 1})
	require.NoError(t, err)
	assert.Equal(t, 2.0, tenantGauge(t, reg, "qrdb_vector_vector_count", "acme"),
		"the next access to the cached home seeds the stored count")
}

// strictVectorRegistry hands out one vector service whose cluster floor is
// strict, recording the tenant each call resolved.
type strictVectorRegistry struct {
	Registry
	svc   VectorService
	asked []string
}

func (r *strictVectorRegistry) VectorService(tenantID, _ string) (VectorServicer, error) {
	r.asked = append(r.asked, tenantID)
	return r.svc, nil
}

func newStrictVectorRegistry(t *testing.T) *strictVectorRegistry {
	t.Helper()
	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger(), WithClusterIsolationPolicyReader(
		fixedClusterIsolationPolicyReader{policy: tenant.ClusterIsolationPolicyStrict}))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return &strictVectorRegistry{svc: svc}
}

// Under a strict cluster floor (a FIPS node's), the RAG pipeline's vector
// store creates its namespace for the tenant the binding resolved: the
// composition's tenant on a node without request authentication; a call
// with no tenant on an authenticated node is still refused. The binding used to resolve the tenant but
// hand the vector service the caller's bare context, so on the unauthenticated
// node the create saw no tenant and the strict floor refused it.
func TestScopedVectorStoreAdapter_StrictFloorCreatesForTheResolvedTenant(t *testing.T) {
	t.Run("unauthenticated composition", func(t *testing.T) {
		reg := newStrictVectorRegistry(t)
		b := NewRAGBinding()
		b.Bind(reg, RAGUnauthenticatedTenant(tenantid.System))
		if err := NewScopedVectorStoreAdapter(b).EnsureNamespace(context.Background(), "docs", 3, "cosine"); err != nil {
			t.Fatalf("EnsureNamespace under a strict floor on an unauthenticated node: %v", err)
		}
		if len(reg.asked) != 1 || reg.asked[0] != tenantid.System {
			t.Fatalf("resolved %v, want [%s]", reg.asked, tenantid.System)
		}
	})
	t.Run("no tenant on an authenticated composition", func(t *testing.T) {
		reg := newStrictVectorRegistry(t)
		b := NewRAGBinding()
		b.Bind(reg)
		err := NewScopedVectorStoreAdapter(b).EnsureNamespace(context.Background(), "docs", 3, "cosine")
		var required *RAGTenantRequiredError
		if !errors.As(err, &required) {
			t.Fatalf("EnsureNamespace with no tenant = %v, want *RAGTenantRequiredError", err)
		}
	})
}

// The vector service's own strict check still refuses a create whose
// context binds no tenant, and admits one that binds the system tenant by
// name (a composition that acts for it).
func TestVectorService_StrictFloorRefusesOnlyAnUnboundCreate(t *testing.T) {
	svc := newStrictVectorRegistry(t).svc
	_, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{Namespace: "docs", Dimension: 3})
	var required *TenantRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("unbound create = %v, want *TenantRequiredError", err)
	}
	ctx := tenant.WithTenantID(context.Background(), tenantid.System)
	if _, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 3}); err != nil {
		t.Fatalf("create bound to the system tenant: %v", err)
	}
}

func newUpsertTestService(t *testing.T) VectorService {
	t.Helper()
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	if _, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "typed", Dimension: 2, DistanceMetric: "COSINE", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	return svc
}

// TestSearchByMetadata_RefusesNegativeOffset proves a negative offset is an
// invalid argument, refused before the scan.
func TestSearchByMetadata_RefusesNegativeOffset(t *testing.T) {
	store := vector.NewMemoryVectorStorage()
	svc, err := NewVectorService(store, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	if _, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "typed", Dimension: 2, DistanceMetric: "COSINE", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if err := store.UpsertVector(ctx, scopedFromContext(ctx, "typed"), &vector.VectorValue{
		ID: 1, Embedding: []float32{1, 0}, Metadata: map[string]string{"topic": "news"},
	}); err != nil {
		t.Fatalf("legacy UpsertVector: %v", err)
	}
	if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "typed", ID: 2, Vector: []float32{0, 1}, Metadata: map[string]interface{}{"topic": "news"},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	resp, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{
		Namespace: "typed", Filters: map[string]interface{}{"topic": "news"}, Offset: -1,
	})
	var invalid *InvalidVectorError
	if !errors.As(err, &invalid) {
		t.Fatalf("SearchByMetadata(offset -1) = %v, %v; want InvalidVectorError", resp, err)
	}
}

// TestUpsertVector_ReportsCreated proves the first upsert of an ID reports
// created and a second upsert of the same ID does not.
func TestUpsertVector_ReportsCreated(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	req := &UpsertVectorRequest{Namespace: "typed", ID: 7, Vector: []float32{0, 1}}
	first, err := svc.UpsertVector(ctx, req)
	if err != nil {
		t.Fatalf("first UpsertVector: %v", err)
	}
	if !first.Created {
		t.Fatal("first upsert: created = false, want true")
	}
	second, err := svc.UpsertVector(ctx, req)
	if err != nil {
		t.Fatalf("second UpsertVector: %v", err)
	}
	if second.Created {
		t.Fatal("second upsert: created = true, want false")
	}
}

// TestUpsertVector_ConcurrentCreateReportsOnce proves concurrent upserts of
// one missing ID report created exactly once.
func TestUpsertVector_ConcurrentCreateReportsOnce(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	const writers = 16
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		created int
		errs    []error
	)
	start := make(chan struct{})
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			resp, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "typed", ID: 9, Vector: []float32{0, 1}})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if resp.Created {
				created++
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(errs) != 0 {
		t.Fatalf("UpsertVector errors: %v", errs)
	}
	if created != 1 {
		t.Fatalf("created reported %d times, want exactly 1", created)
	}
}

// TestUpsertVector_RaceWithDeleteReportsStoredState proves an upsert racing a
// delete reports created consistently with the order the two writes took:
// the upsert created the vector exactly when it ran after the delete.
func TestUpsertVector_RaceWithDeleteReportsStoredState(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	for round := 0; round < 32; round++ {
		if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "typed", ID: 11, Vector: []float32{0, 1}}); err != nil {
			t.Fatalf("round %d seed UpsertVector: %v", round, err)
		}
		var (
			wg        sync.WaitGroup
			resp      *UpsertVectorResponse
			upErr     error
			deleteErr error
		)
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			resp, upErr = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "typed", ID: 11, Vector: []float32{1, 0}})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, deleteErr = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "typed", ID: 11})
		}()
		close(start)
		wg.Wait()
		if upErr != nil {
			t.Fatalf("round %d UpsertVector: %v", round, upErr)
		}
		if deleteErr != nil {
			t.Fatalf("round %d DeleteVector: %v", round, deleteErr)
		}
		_, getErr := svc.GetVector(ctx, &GetVectorRequest{Namespace: "typed", ID: 11})
		stored := getErr == nil
		// Upsert last: the vector is stored and the upsert created it after
		// the delete. Delete last: the vector is gone and the upsert replaced
		// the seeded one.
		if resp.Created != stored {
			t.Fatalf("round %d: created = %v, stored after both writes = %v (get err %v)",
				round, resp.Created, stored, getErr)
		}
	}
}

// TestHybridSearch_NumericFilterMatchesStringMetadata proves a numeric filter
// value matches a record that stores the same value as a string.
func TestHybridSearch_NumericFilterMatchesStringMetadata(t *testing.T) {
	svc := newUpsertTestService(t)
	ctx := context.Background()
	if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "typed", ID: 1, Vector: []float32{1, 0}, Metadata: map[string]interface{}{"price": "5"},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	resp, err := svc.HybridSearch(ctx, &HybridSearchRequest{
		Namespace: "typed", QueryVector: []float32{1, 0}, K: 5,
		MetadataFilter: map[string]interface{}{"price": 5}, IncludeMetadata: true,
	})
	if err != nil {
		t.Fatalf("HybridSearch: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].ID != 1 {
		t.Fatalf("HybridSearch(price = 5) = %+v; want ID 1", resp.Results)
	}
}
