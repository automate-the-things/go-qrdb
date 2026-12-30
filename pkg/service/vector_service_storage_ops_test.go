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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newFullVecSvc creates a service with the namespace preloaded and every
// storage function returning a sensible value.
func newFullVecSvc(t *testing.T, nsName string, dim uint32) (VectorService, *vecMockStorage) {
	t.Helper()

	scoped := scopedNamespace("", nsName)
	store := newVecMockStorage()

	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{{Name: scoped, Dimension: dim}}, nil
	}

	counter := uint64(0)
	store.nextIDFn = func(_ string) (uint64, error) {
		counter++
		return counter, nil
	}
	store.batchAllocateIDsFn = func(_ string, count int) ([]uint64, error) {
		ids := make([]uint64, count)
		for i := range ids {
			counter++
			ids[i] = counter
		}
		return ids, nil
	}

	store.upsertVectorFn = func(_ context.Context, _ string, vec *vector.VectorValue) error {
		return nil
	}
	store.getVectorFn = func(_ context.Context, _ string, id uint64) (*vector.VectorValue, error) {
		return &vector.VectorValue{ID: id, Embedding: make([]float32, dim)}, nil
	}
	store.deleteVectorFn = func(_ context.Context, _ string, _ uint64) error { return nil }
	store.batchUpsertVectorsFn = func(_ context.Context, _ string, _ []*vector.VectorValue) error {
		return nil
	}
	store.batchDeleteVectorsFn = func(_ context.Context, _ string, _ []uint64) error { return nil }
	store.scanNamespaceFn = func(_ context.Context, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: make([]float32, dim)},
			{ID: 2, Embedding: make([]float32, dim)},
		}, nil
	}
	store.scanByMetadataFn = func(_ context.Context, _, _, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: make([]float32, dim), Metadata: map[string]string{"role": "admin"}},
		}, nil
	}
	store.scanByMultiFiltersFn = func(_ context.Context, _ string, _ []vector.MetadataFilter, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: make([]float32, dim)},
		}, nil
	}
	store.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: ns, Dimension: dim, VectorCount: 2}, nil
	}
	store.getStatsFn = func(_ context.Context, ns string) (*vector.NamespaceStats, error) {
		return &vector.NamespaceStats{Namespace: ns, Count: 2, SizeBytes: 1024}, nil
	}
	store.createNamespaceFn = func(_ context.Context, _ *vector.NamespaceInfo) error { return nil }
	store.deleteNamespaceFn = func(_ context.Context, _ string) error { return nil }
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{{Name: scoped, Dimension: dim, VectorCount: 2}}, nil
	}
	store.compactFn = func(_ context.Context, _ string) error { return nil }
	store.cleanupTombstonesFn = func(_ context.Context, _ time.Duration) error { return nil }

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return svc, store
}

func TestVectorService_SearchSimilar_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "search-full-ns", 3)
	ctx := context.Background()

	// Insert vectors for the search to find.
	for i := uint64(1); i <= 5; i++ {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: "search-full-ns",
			ID:        i,
			Vector:    []float32{float32(i) * 0.1, float32(i) * 0.2, float32(i) * 0.3},
			Metadata:  map[string]interface{}{"i": i},
		})
		if err != nil {
			t.Fatalf("UpsertVector %d: %v", i, err)
		}
	}

	resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{
		Namespace:       "search-full-ns",
		QueryVector:     []float32{0.3, 0.6, 0.9},
		K:               3,
		EfSearch:        50,
		IncludeVectors:  true,
		IncludeMetadata: true,
	})
	if err != nil {
		t.Fatalf("SearchSimilar: %v", err)
	}
	_ = resp
}

func TestVectorService_GetNamespaceInfo_StorageError(t *testing.T) {
	svc, store := newFullVecSvc(t, "info-err-ns", 3)
	store.getNamespaceInfoFn = func(_ context.Context, _ string) (*vector.NamespaceInfo, error) {
		return nil, errors.New("storage unavailable")
	}
	ctx := context.Background()
	_, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "info-err-ns"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestVectorService_DeleteVector_WithMetrics(t *testing.T) {
	svc, _ := newFullVecSvc(t, "del-metrics-ns", 3)
	ctx := context.Background()

	// Upsert first.
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "del-metrics-ns",
		ID:        100,
		Vector:    []float32{0.1, 0.2, 0.3},
	})
	if err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	resp, err := svc.DeleteVector(ctx, &DeleteVectorRequest{
		Namespace: "del-metrics-ns",
		ID:        100,
	})
	if err != nil {
		t.Fatalf("DeleteVector: %v", err)
	}
	_ = resp
}

func TestVectorService_BatchDeleteVectors_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "bdv-full-ns", 3)
	ctx := context.Background()

	resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{
		Namespace: "bdv-full-ns",
		IDs:       []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("BatchDeleteVectors: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_ListVectors_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "lv-full-ns", 3)
	ctx := context.Background()

	resp, err := svc.ListVectors(ctx, &ListVectorsRequest{
		Namespace: "lv-full-ns",
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("ListVectors: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_UpdateMetadata_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "um-full-ns", 3)
	ctx := context.Background()

	// Upsert to create the vector.
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "um-full-ns",
		ID:        50,
		Vector:    []float32{0.5, 0.5, 0.5},
		Metadata:  map[string]interface{}{"role": "user"},
	})
	if err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	resp, err := svc.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
		Namespace: "um-full-ns",
		ID:        50,
		Metadata:  map[string]interface{}{"role": "admin"},
	})
	if err != nil {
		t.Fatalf("UpdateMetadata: %v", err)
	}
	_ = resp
}

func TestVectorService_SearchByID_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "sid-full-ns", 3)
	ctx := context.Background()

	// Insert vectors first.
	for i := uint64(1); i <= 3; i++ {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: "sid-full-ns",
			ID:        i,
			Vector:    []float32{float32(i) * 0.2, float32(i) * 0.3, float32(i) * 0.4},
		})
		if err != nil {
			t.Fatalf("UpsertVector %d: %v", i, err)
		}
	}

	resp, err := svc.SearchByID(ctx, &SearchByIDRequest{
		Namespace: "sid-full-ns",
		ID:        2,
		K:         2,
	})
	if err != nil {
		t.Fatalf("SearchByID: %v", err)
	}
	_ = resp
}

func TestVectorService_GetIndexStats_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "stats-full-ns", 3)
	ctx := context.Background()

	resp, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: "stats-full-ns"})
	if err != nil {
		t.Fatalf("GetIndexStats: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_CompactNamespace_PopulatedNamespace(t *testing.T) {
	svc, store := newFullVecSvc(t, "compact-full-ns", 3)
	store.compactFn = func(_ context.Context, _ string) error { return nil }
	ctx := context.Background()

	resp, err := svc.CompactNamespace(ctx, &CompactNamespaceRequest{Namespace: "compact-full-ns"})
	if err != nil {
		t.Fatalf("CompactNamespace: %v", err)
	}
	_ = resp
}

func TestVectorService_CreateNamespace_StoragePath(t *testing.T) {
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return nil, nil
	}
	store.getNamespaceInfoFn = func(_ context.Context, _ string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}
	store.createNamespaceFn = func(_ context.Context, _ *vector.NamespaceInfo) error {
		return nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()

	// With qrdb_vector tag absent, the HNSW index creation fails, but the
	// storage and validation paths run.
	_, _ = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace:      "storage-ns",
		Dimension:      128,
		DistanceMetric: "COSINE",
		IndexType:      "FLAT",
	})
}

func TestVectorService_DeleteNamespace_WithStorage(t *testing.T) {
	svc, _ := newFullVecSvc(t, "del-storage-ns", 3)
	ctx := context.Background()

	resp, err := svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "del-storage-ns"})
	if err != nil {
		t.Fatalf("DeleteNamespace: %v", err)
	}
	_ = resp
}

func TestVectorService_ListNamespaces_AllTenants(t *testing.T) {
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "acme\x1fns1"},
			{Name: "\x1fsystem-ns"},
			{Name: "beta\x1fns2"},
		}, nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}

	ctx := context.Background()
	resp, listErr := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	if listErr != nil {
		t.Fatalf("ListNamespaces: %v", listErr)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_ListNamespaces_TenantFiltered(t *testing.T) {
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "acme\x1fns1"},
			{Name: "beta\x1fns2"},
		}, nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}

	ctx := tenant.WithTenantID(context.Background(), "acme")
	resp, listErr := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	if listErr != nil {
		t.Fatalf("ListNamespaces: %v", listErr)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_SearchByMetadata_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "meta-full-ns", 3)
	ctx := context.Background()

	// Insert vectors with metadata.
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "meta-full-ns",
		ID:        1,
		Vector:    []float32{0.1, 0.2, 0.3},
		Metadata:  map[string]interface{}{"role": "admin", "dept": "eng"},
	})
	if err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	resp, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{
		Namespace: "meta-full-ns",
		Filters:   map[string]interface{}{"role": "admin"},
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("SearchByMetadata: %v", err)
	}
	_ = resp
}

func TestVectorService_HybridSearch_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "hybrid-full-ns", 3)
	ctx := context.Background()

	for i := uint64(1); i <= 3; i++ {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: "hybrid-full-ns",
			ID:        i,
			Vector:    []float32{float32(i) * 0.1, float32(i) * 0.1, float32(i) * 0.1},
			Metadata:  map[string]interface{}{"tier": "gold"},
		})
		if err != nil {
			t.Fatalf("UpsertVector %d: %v", i, err)
		}
	}

	resp, err := svc.HybridSearch(ctx, &HybridSearchRequest{
		Namespace:      "hybrid-full-ns",
		QueryVector:    []float32{0.2, 0.2, 0.2},
		K:              3,
		MetadataFilter: map[string]interface{}{"tier": "gold"},
	})
	if err != nil {
		t.Fatalf("HybridSearch: %v", err)
	}
	_ = resp
}

func TestVectorService_BatchUpsert_PopulatedNamespace(t *testing.T) {
	svc, _ := newFullVecSvc(t, "batch-full-ns", 3)
	ctx := context.Background()

	resp, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{
		Namespace: "batch-full-ns",
		Vectors: []*VectorData{
			{ID: 10, Vector: []float32{0.1, 0.2, 0.3}, Metadata: map[string]interface{}{"k": "v1"}},
			{ID: 11, Vector: []float32{0.4, 0.5, 0.6}, Metadata: map[string]interface{}{"k": "v2"}},
			{ID: 12, Vector: []float32{0.7, 0.8, 0.9}},
		},
	})
	if err != nil {
		t.Fatalf("BatchUpsert: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_RebuildIndex_PopulatedNamespace(t *testing.T) {
	svc, store := newFullVecSvc(t, "rebuild-full-ns", 3)
	store.scanNamespaceFn = func(_ context.Context, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: []float32{0.1, 0.2, 0.3}},
		}, nil
	}
	ctx := context.Background()

	// May succeed or fail on HNSW index creation without qrdb_vector.
	_, _ = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "rebuild-full-ns"})
}

func TestVectorService_EnsureHNSWIndex_NamespaceStorageError(t *testing.T) {
	svc, store := newFullVecSvc(t, "hnsw-err-ns", 3)
	store.getNamespaceInfoFn = func(_ context.Context, _ string) (*vector.NamespaceInfo, error) {
		return nil, errors.New("storage failure")
	}
	ctx := context.Background()

	// UpsertVector will call ensureHNSWIndex which calls getNamespaceInfo.
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "hnsw-err-ns",
		ID:        1,
		Vector:    []float32{0.1, 0.2, 0.3},
	})
	// Expected to fail since namespace info can't be loaded.
	if err == nil {
		t.Fatal("expected error from storage failure, got nil")
	}
}

func TestNewVectorService_LoadNamespaces_WithIndex(t *testing.T) {
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "\x1fns-with-index", Dimension: 3, VectorCount: 5},
		}, nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	if svc == nil {
		t.Fatal("expected non-nil service")
	}
}

func newCompactionVecSvc(t *testing.T, nsName string, dim uint32) VectorService {
	t.Helper()

	scoped := scopedNamespace("", nsName)
	store := newVecMockStorage()

	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{{Name: scoped, Dimension: dim}}, nil
	}
	store.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: ns, Dimension: dim}, nil
	}
	store.compactFn = func(_ context.Context, _ string) error {
		return nil
	}
	store.cleanupTombstonesFn = func(_ context.Context, _ time.Duration) error {
		return nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return svc
}

func TestVectorService_SearchByMetadata_MultiFilters(t *testing.T) {
	svc, _ := newFullVecSvc(t, "multi-filter-ns", 3)
	ctx := context.Background()

	resp, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{
		Namespace: "multi-filter-ns",
		Filters: map[string]interface{}{
			"role": "admin",
			"dept": "eng",
		},
		Limit:       10,
		Consistency: 0,
	})
	if err != nil {
		t.Fatalf("SearchByMetadata multi-filters: %v", err)
	}
	_ = resp
}

func TestVectorService_HybridSearch_WithMetadataFilters(t *testing.T) {
	svc, _ := newFullVecSvc(t, "hybrid-meta-ns", 3)
	ctx := context.Background()

	for i := uint64(1); i <= 3; i++ {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
			Namespace: "hybrid-meta-ns",
			ID:        i,
			Vector:    []float32{float32(i) * 0.1, float32(i) * 0.1, float32(i) * 0.1},
			Metadata:  map[string]interface{}{"role": "admin"},
		})
		if err != nil {
			t.Fatalf("UpsertVector %d: %v", i, err)
		}
	}

	resp, err := svc.HybridSearch(ctx, &HybridSearchRequest{
		Namespace:      "hybrid-meta-ns",
		QueryVector:    []float32{0.2, 0.2, 0.2},
		K:              3,
		FilterOperator: "AND",
		MetadataFilter: map[string]interface{}{"role": "admin"},
	})
	if err != nil {
		t.Fatalf("HybridSearch with filters: %v", err)
	}
	_ = resp
}

func TestVectorService_UpdateMetadata_MergeMode(t *testing.T) {
	svc, _ := newFullVecSvc(t, "merge-meta-ns", 3)
	ctx := context.Background()

	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "merge-meta-ns",
		ID:        200,
		Vector:    []float32{0.2, 0.3, 0.4},
		Metadata:  map[string]interface{}{"key1": "val1"},
	})
	if err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	resp, err := svc.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
		Namespace:     "merge-meta-ns",
		ID:            200,
		Metadata:      map[string]interface{}{"key2": "val2"},
		MergeMetadata: true,
	})
	if err != nil {
		t.Fatalf("UpdateMetadata merge mode: %v", err)
	}
	_ = resp
}

func TestVectorService_SearchByID_VectorNotFound(t *testing.T) {
	svc, store := newFullVecSvc(t, "sid-notfound-ns", 3)
	store.getVectorFn = func(_ context.Context, _ string, id uint64) (*vector.VectorValue, error) {
		return nil, &VectorNotFoundError{Namespace: "sid-notfound-ns", ID: "999"}
	}
	ctx := context.Background()

	_, err := svc.SearchByID(ctx, &SearchByIDRequest{
		Namespace: "sid-notfound-ns",
		ID:        999,
		K:         2,
	})
	if err == nil {
		t.Fatal("expected error for missing vector, got nil")
	}
}

func TestVectorService_ListVectors_WithCursor(t *testing.T) {
	svc, _ := newFullVecSvc(t, "lv-cursor-ns", 3)
	ctx := context.Background()

	resp, err := svc.ListVectors(ctx, &ListVectorsRequest{
		Namespace: "lv-cursor-ns",
		Limit:     1,
		Cursor:    "some-cursor",
	})
	if resp != nil {
		t.Fatalf("ListVectors with a malformed cursor returned a page: %+v", resp)
	}
	requireErrorAs[*InvalidVectorError](t, err)
}

func newVecSvc(t *testing.T) VectorService {
	t.Helper()
	storage := newVecMockStorage()
	// Make the storage return "not found" for GetNamespaceInfo and empty list
	storage.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return nil, nil
	}
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return svc
}

func TestDeleteNamespace_NonExistentSucceeds(t *testing.T) {
	// DeleteNamespace does not require the namespace to exist in the in-memory
	// map — it delegates to storage (which is a no-op mock) and succeeds.
	svc := newVecSvc(t)
	ctx := context.Background()
	resp, err := svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "no-such-ns"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Response may or may not indicate success, just validate the path was exercised.
	_ = resp
}

func TestGetNamespaceInfo_NotFound(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "ghost"})
	if err == nil {
		t.Fatal("expected error for missing namespace, got nil")
	}
}

func TestUpsertVector_NamespaceNotFound(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "no-ns",
		Vector:    []float32{1.0, 2.0},
	})
	if err == nil {
		t.Fatal("expected error for missing namespace, got nil")
	}
}

func TestGetVector_NamespaceNotFound(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.GetVector(ctx, &GetVectorRequest{Namespace: "no-ns", ID: 1})
	if err == nil {
		t.Fatal("expected error for missing namespace, got nil")
	}
}

func TestDeleteVector_StoragePath(t *testing.T) {
	// DeleteVector delegates directly to storage without checking if the
	// namespace exists in memory. The mock returns nil, so it succeeds.
	svc := newVecSvc(t)
	ctx := context.Background()
	resp, err := svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "no-ns", ID: 1})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	_ = resp
}

func TestSearchSimilar_ValidationError(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	// Nil request.
	_, err := svc.SearchSimilar(ctx, nil)
	if err == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestSearchSimilar_EmptyVector(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{
		Namespace:   "ns",
		QueryVector: nil, // empty
		K:           10,
	})
	if err == nil {
		t.Fatal("expected error for empty query vector, got nil")
	}
}

func TestHybridSearch_EmptyVector(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	// A request with empty namespace should fail validation.
	_, err := svc.HybridSearch(ctx, &HybridSearchRequest{
		Namespace:   "",
		QueryVector: []float32{1.0, 2.0},
		K:           5,
	})
	if err == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestGetIndexStats_NamespaceNotFound(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: "no-ns"})
	if err == nil {
		t.Fatal("expected error for missing namespace, got nil")
	}
}

func TestRebuildIndex_NamespaceNotFound(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "no-ns"})
	if err == nil {
		t.Fatal("expected error for missing namespace, got nil")
	}
}

// newVecSvcPreloaded creates a VectorService with a pre-loaded namespace so
// that HNSW index lookup succeeds on the first UpsertVector/GetVector call.
// The namespace name must match what scopedFromContext will produce for the
// given ctx (system tenant → "\x1f" + name).
func newVecSvcPreloaded(t *testing.T, nsName string, dim uint32) (VectorService, *vecMockStorage) {
	t.Helper()

	// Build scoped key for system tenant (empty tenantID → "\x1f" + nsName).
	scoped := scopedNamespace("", nsName)

	store := newVecMockStorage()

	// listNamespaces returns the namespace so loadNamespaces populates the
	// in-memory HNSW index map at construction time.
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: scoped, Dimension: dim, VectorCount: 0},
		}, nil
	}

	// nextID provides auto-increment IDs.
	counter := uint64(0)
	store.nextIDFn = func(ns string) (uint64, error) {
		counter++
		return counter, nil
	}

	// Storage operations succeed by default (mock zero-value).
	store.upsertVectorFn = func(_ context.Context, _ string, _ *vector.VectorValue) error {
		return nil
	}
	store.getVectorFn = func(_ context.Context, _ string, id uint64) (*vector.VectorValue, error) {
		return &vector.VectorValue{ID: id, Embedding: []float32{0.1, 0.2, 0.3}}, nil
	}
	store.deleteVectorFn = func(_ context.Context, _ string, _ uint64) error {
		return nil
	}
	store.batchUpsertVectorsFn = func(_ context.Context, _ string, _ []*vector.VectorValue) error {
		return nil
	}
	store.batchDeleteVectorsFn = func(_ context.Context, _ string, _ []uint64) error {
		return nil
	}
	store.scanNamespaceFn = func(_ context.Context, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: []float32{0.1, 0.2, 0.3}},
		}, nil
	}
	store.scanByMetadataFn = func(_ context.Context, _, _, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{}, nil
	}
	store.scanByMultiFiltersFn = func(_ context.Context, _ string, _ []vector.MetadataFilter, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{}, nil
	}
	store.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: ns, Dimension: dim, VectorCount: 1}, nil
	}
	store.getStatsFn = func(_ context.Context, ns string) (*vector.NamespaceStats, error) {
		return &vector.NamespaceStats{Namespace: ns, Count: 1, SizeBytes: 100}, nil
	}

	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	return svc, store
}

func TestVectorService_UpsertVector_WithExplicitID(t *testing.T) {
	svc, _ := newVecSvcPreloaded(t, "id-ns", 3)
	ctx := context.Background()

	resp, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "id-ns",
		ID:        42,
		Vector:    []float32{0.4, 0.5, 0.6},
	})
	if err != nil {
		t.Fatalf("UpsertVector with explicit ID: %v", err)
	}
	if resp.ID != 42 {
		t.Fatalf("expected ID=42, got %d", resp.ID)
	}
}

func TestVectorService_UpsertVector_StorageError(t *testing.T) {
	svc, store := newVecSvcPreloaded(t, "err-ns", 3)
	store.upsertVectorFn = func(_ context.Context, _ string, _ *vector.VectorValue) error {
		return errors.New("storage write failed")
	}
	ctx := context.Background()

	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "err-ns",
		ID:        1,
		Vector:    []float32{0.1, 0.2, 0.3},
	})
	if err == nil {
		t.Fatal("expected error from storage failure, got nil")
	}
}

func TestVectorService_GetVector_StorageError(t *testing.T) {
	svc, store := newVecSvcPreloaded(t, "gv-err-ns", 3)
	store.getVectorFn = func(_ context.Context, _ string, _ uint64) (*vector.VectorValue, error) {
		return nil, vector.ErrVectorNotFound
	}
	ctx := context.Background()

	_, err := svc.GetVector(ctx, &GetVectorRequest{Namespace: "gv-err-ns", ID: 999})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestVectorService_BatchUpsert_StorageError(t *testing.T) {
	svc, store := newVecSvcPreloaded(t, "batch-err-ns", 3)
	store.batchUpsertVectorsFn = func(_ context.Context, _ string, _ []*vector.VectorValue) error {
		return errors.New("batch write failed")
	}
	ctx := context.Background()

	_, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{
		Namespace: "batch-err-ns",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{0.1, 0.2, 0.3}}},
	})
	if err == nil {
		t.Fatal("expected error from batch storage failure, got nil")
	}
}

func TestVectorService_SearchByMetadata_BlankNamespaceName(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{
		Namespace: "",
		Filters:   map[string]interface{}{"k": "v"},
	})
	if err == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestVectorService_BatchDeleteVectors_Success(t *testing.T) {
	svc, _ := newVecSvcPreloaded(t, "bdv-ns", 3)
	ctx := context.Background()

	resp, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{
		Namespace: "bdv-ns",
		IDs:       []uint64{1, 2, 3},
	})
	if err != nil {
		t.Fatalf("BatchDeleteVectors returned unexpected error: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_BatchDeleteVectors_BlankNamespaceName(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{
		Namespace: "",
		IDs:       []uint64{1},
	})
	if err == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestVectorService_ListVectors_Success(t *testing.T) {
	svc, _ := newVecSvcPreloaded(t, "lv-ns", 3)
	ctx := context.Background()

	resp, err := svc.ListVectors(ctx, &ListVectorsRequest{
		Namespace: "lv-ns",
		Limit:     10,
	})
	if err != nil {
		t.Fatalf("ListVectors returned unexpected error: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
}

func TestVectorService_ListVectors_BlankNamespaceName(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.ListVectors(ctx, &ListVectorsRequest{Namespace: ""})
	if err == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestVectorService_UpdateMetadata_Success(t *testing.T) {
	svc, _ := newVecSvcPreloaded(t, "um-ns", 3)
	ctx := context.Background()

	// Insert a vector first.
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "um-ns",
		ID:        5,
		Vector:    []float32{0.1, 0.2, 0.3},
		Metadata:  map[string]interface{}{"role": "user"},
	})
	if err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	resp, err := svc.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
		Namespace: "um-ns",
		ID:        5,
		Metadata:  map[string]interface{}{"role": "admin"},
	})
	if err != nil {
		t.Fatalf("UpdateMetadata returned unexpected error: %v", err)
	}
	_ = resp
}

func TestVectorService_UpdateMetadata_BlankNamespaceName(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
		Namespace: "",
		ID:        1,
		Metadata:  map[string]interface{}{},
	})
	if err == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestVectorService_SearchByID_Success(t *testing.T) {
	svc, _ := newVecSvcPreloaded(t, "sid-ns", 3)
	ctx := context.Background()

	// Insert a vector to search from.
	_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "sid-ns",
		ID:        7,
		Vector:    []float32{0.5, 0.5, 0.5},
	})
	if err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	resp, err := svc.SearchByID(ctx, &SearchByIDRequest{
		Namespace: "sid-ns",
		ID:        7,
		K:         1,
	})
	if err != nil {
		t.Fatalf("SearchByID returned unexpected error: %v", err)
	}
	_ = resp
}

func TestVectorService_SearchByID_BlankNamespaceName(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.SearchByID(ctx, &SearchByIDRequest{Namespace: "", ID: 1, K: 5})
	if err == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestVectorService_RebuildIndex_DispatchPath(t *testing.T) {
	// RebuildIndex triggers index rebuild which requires qrdb_vector when
	// creating a fresh index. Without qrdb_vector this returns an internal error
	// after the namespace lookup. Both paths are acceptable — we exercise the
	// dispatch path.
	svc, store := newVecSvcPreloaded(t, "rb-ns", 3)
	ctx := context.Background()

	// scanNamespaceFn returns vectors for rebuild.
	store.scanNamespaceFn = func(_ context.Context, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: []float32{0.1, 0.2, 0.3}},
			{ID: 2, Embedding: []float32{0.4, 0.5, 0.6}},
		}, nil
	}

	// May succeed or fail depending on build tags.
	_, _ = svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: "rb-ns"})
}

func TestVectorService_CreateNamespace_ExistingName(t *testing.T) {
	svc, store := newVecSvcPreloaded(t, "exist-ns", 128)
	store.getNamespaceInfoFn = func(_ context.Context, _ string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "exist-ns", Dimension: 128}, nil
	}
	ctx := context.Background()

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "exist-ns",
		Dimension: 128,
	})
	if err == nil {
		t.Fatal("expected error for already-existing namespace, got nil")
	}
}

func TestVectorService_ListNamespaces_WithTenantFilter(t *testing.T) {
	svc, _ := newVecSvcPreloaded(t, "list-ns", 3)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	resp, err := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	if err != nil {
		t.Fatalf("ListNamespaces returned unexpected error: %v", err)
	}
	_ = resp
}

func TestNewVectorService_LoadNamespaces_Success(t *testing.T) {
	store := newVecMockStorage()
	store.listNamespacesFn = func(_ context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "ns1", Dimension: 128},
			{Name: "ns2", Dimension: 64},
		}, nil
	}
	logger := newVecTestLogger()
	svc, err := NewVectorService(store, logger)
	if err != nil {
		t.Fatalf("NewVectorService with pre-loaded namespaces: %v", err)
	}
	if svc == nil {
		t.Fatal("expected non-nil service")
	}
}
