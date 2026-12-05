//go:build qrdb_vector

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

package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// =============================================================================
// Test Helper: Create a VectorService with a pre-populated namespace
// =============================================================================

// newVecSvcWithNamespace creates a mock-backed vector service that recognises
// the given logical namespace name. The mock intercepts storage calls for the
// system-tenant-scoped version of the namespace (because test contexts carry
// no explicit tenant → tenant.FromContext returns SystemTenantID).
func newVecSvcWithNamespace(t *testing.T, namespace string, dimension uint32) (VectorService, *vecMockStorage) {
	t.Helper()
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	// The scoped name used for system-tenant requests.
	scoped := scopedNamespace(tenantid.System, namespace)

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{
				Name:           scoped,
				Dimension:      dimension,
				VectorCount:    0,
				DistanceMetric: "L2",
				IndexType:      "HNSW",
				CreatedAt:      time.Now().UnixNano(),
				UpdatedAt:      time.Now().UnixNano(),
			},
		}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, ns string) (*vector.NamespaceInfo, error) {
		if ns == scoped {
			return &vector.NamespaceInfo{
				Name:           scoped,
				Dimension:      dimension,
				VectorCount:    0,
				DistanceMetric: "L2",
				IndexType:      "HNSW",
				CreatedAt:      time.Now().UnixNano(),
				UpdatedAt:      time.Now().UnixNano(),
			}, nil
		}
		return nil, vector.ErrNamespaceNotFound
	}

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)
	attachPrefixHomes(t, svc)
	return svc, storage
}

// =============================================================================
// CreateNamespace - Coverage paths
// These tests exercise the full CreateNamespace code path including storage
// creation, metadata conversion, distance metric defaulting, index type
// defaulting, and index config parsing. Without the vector build tag,
// HNSW index creation fails after storage write, which is expected.
// =============================================================================

func TestVecCreateNamespace_MetadataConversionAndStorageWrite(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	var createdInfo *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		createdInfo = info
		return nil
	}

	// This exercises: validation, closed check, already-exists check (miss),
	// metadata conversion, distance metric defaulting, index type defaulting,
	// storage.CreateNamespace call, then HNSW creation (which may fail without tag)
	_, _ = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace:      "meta-ns",
		Dimension:      256,
		DistanceMetric: "COSINE",
		IndexType:      "HNSW",
		Metadata:       map[string]interface{}{"description": "test namespace"},
	})

	// Verify storage was called with the scoped name and converted metadata.
	require.NotNil(t, createdInfo)
	assert.Equal(t, scopedNamespace(tenantid.System, "meta-ns"), createdInfo.Name)
	assert.Equal(t, uint32(256), createdInfo.Dimension)
	assert.Equal(t, "COSINE", createdInfo.DistanceMetric)
	assert.Equal(t, "HNSW", createdInfo.IndexType)
	assert.Equal(t, "test namespace", createdInfo.Metadata["description"])
}

func TestVecCreateNamespace_IndexConfigParsing(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	var createdInfo *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		createdInfo = info
		return nil
	}

	// Exercise index config parsing with valid and invalid values
	_, _ = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "idx-ns",
		Dimension: 128,
		IndexConfig: map[string]string{
			"m":               "32",
			"ef_construction": "400",
			"ef_search":       "100",
		},
	})

	require.NotNil(t, createdInfo)
	assert.Equal(t, "32", createdInfo.IndexConfig["m"])
	assert.Equal(t, "400", createdInfo.IndexConfig["ef_construction"])
}

func TestVecCreateNamespace_InvalidIndexConfigParsing(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	var createdInfo *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		createdInfo = info
		return nil
	}

	// Exercise invalid index config parsing (logs warnings but continues)
	_, _ = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "bad-idx-ns",
		Dimension: 128,
		IndexConfig: map[string]string{
			"m":               "not-a-number",
			"ef_construction": "also-bad",
			"ef_search":       "nope",
		},
	})

	require.NotNil(t, createdInfo)
	assert.Equal(t, "not-a-number", createdInfo.IndexConfig["m"])
}

func TestVecCreateNamespace_DefaultDistanceMetricAndIndexType(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	var createdInfo *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		createdInfo = info
		return nil
	}

	// Empty DistanceMetric and IndexType should default to "L2" and "HNSW"
	_, _ = svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace:      "default-ns",
		Dimension:      64,
		DistanceMetric: "",
		IndexType:      "",
	})

	require.NotNil(t, createdInfo)
	assert.Equal(t, "L2", createdInfo.DistanceMetric)
	assert.Equal(t, "HNSW", createdInfo.IndexType)
}

func TestVecCreateNamespace_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "closed-ns",
		Dimension: 128,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecCreateNamespace_StorageCreateError(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		return errors.New("disk full")
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "fail-ns",
		Dimension: 128,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*VectorOperationError](t, err)
}

// =============================================================================
// DeleteNamespace - New coverage paths
// =============================================================================

func TestVecDeleteNamespace_StorageError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "del-fail", 128)

	storage.deleteNamespaceFn = func(ctx context.Context, ns string) error {
		return errors.New("storage error")
	}

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "del-fail",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecDeleteNamespace_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecDeleteNamespace_WithVectorCount(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "del-ns", 128)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:        "del-ns",
			Dimension:   128,
			VectorCount: 42,
		}, nil
	}
	storage.deleteNamespaceFn = func(ctx context.Context, ns string) error {
		return nil
	}

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "del-ns",
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, uint64(42), resp.VectorsDeleted)
}

// =============================================================================
// ListNamespaces - New coverage paths
// =============================================================================

func TestVecListNamespaces_WithPrefix(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "prod-ns-1", Dimension: 128},
			{Name: "prod-ns-2", Dimension: 128},
			{Name: "dev-ns-1", Dimension: 128},
		}, nil
	}

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{
		Prefix: "prod-",
	})
	require.NoError(t, err)
	assert.Equal(t, 2, resp.TotalCount)
}

func TestVecListNamespaces_Pagination(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		nsList := make([]vector.NamespaceInfo, 5)
		for i := range nsList {
			nsList[i] = vector.NamespaceInfo{Name: "ns-" + string(rune('a'+i)), Dimension: 128}
		}
		return nsList, nil
	}

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{
		Limit:  2,
		Offset: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, 5, resp.TotalCount)
	assert.Len(t, resp.Namespaces, 2)
}

func TestVecListNamespaces_LimitCapping(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{
		Limit: 5000,
	})
	require.NoError(t, err)
	assert.NotNil(t, resp)
}

func TestVecListNamespaces_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecListNamespaces_OffsetBeyondCount(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "ns-a", Dimension: 128},
		}, nil
	}

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{
		Offset: 100,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, resp.TotalCount)
	assert.Empty(t, resp.Namespaces)
}

func TestVecListNamespaces_TenantFiltering(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	// Use scoped names so filterNamespacesByTenant correctly identifies the
	// owner via unscopedNamespace. The TenantID field is set for display only.
	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: scopedNamespace("tenant-a", "docs"), TenantID: "tenant-a"},
			{Name: scopedNamespace("tenant-b", "docs"), TenantID: "tenant-b"},
		}, nil
	}

	// tenant-a should only see their own namespace.
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	resp, err := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	require.NoError(t, err)
	assert.Equal(t, 1, resp.TotalCount)
	require.Len(t, resp.Namespaces, 1)
	// Response namespace name should be the logical (unscoped) name.
	assert.Equal(t, "docs", resp.Namespaces[0].Namespace)
}

// =============================================================================
// GetNamespaceInfo - New coverage paths
// =============================================================================

func TestVecGetNamespaceInfo_DefaultValues(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:      "bare-ns",
			Dimension: 64,
		}, nil
	}

	resp, err := svc.GetNamespaceInfo(context.Background(), &GetNamespaceInfoRequest{
		Namespace: "bare-ns",
	})
	require.NoError(t, err)
	assert.Equal(t, "L2", resp.DistanceMetric)
	assert.Equal(t, "HNSW", resp.IndexType)
	assert.NotNil(t, resp.IndexConfig)
	assert.NotNil(t, resp.Metadata)
}

func TestVecGetNamespaceInfo_NotFound(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetNamespaceInfo(context.Background(), &GetNamespaceInfoRequest{
		Namespace: "nonexistent",
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*NamespaceNotFoundError](t, err)
}

func TestVecGetNamespaceInfo_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.GetNamespaceInfo(context.Background(), &GetNamespaceInfoRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecGetNamespaceInfo_WithFullData(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:           "full-ns",
			Dimension:      128,
			VectorCount:    42,
			DistanceMetric: "COSINE",
			IndexType:      "HNSW",
			Metadata:       map[string]string{"key": "value"},
			IndexConfig:    map[string]string{"m": "16"},
			CreatedAt:      1000,
			UpdatedAt:      2000,
		}, nil
	}

	resp, err := svc.GetNamespaceInfo(context.Background(), &GetNamespaceInfoRequest{
		Namespace: "full-ns",
	})
	require.NoError(t, err)
	assert.Equal(t, "full-ns", resp.Namespace)
	assert.Equal(t, uint32(128), resp.Dimension)
	assert.Equal(t, uint64(42), resp.VectorCount)
	assert.Equal(t, "COSINE", resp.DistanceMetric)
	assert.Equal(t, "value", resp.Metadata["key"])
	assert.Equal(t, "16", resp.IndexConfig["m"])
}

// =============================================================================
// UpsertVector - New coverage paths
// =============================================================================

func TestVecUpsert_WithMetadata(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "vectors", 3)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "vectors",
		ID:        2,
		Vector:    []float32{1.0, 2.0, 3.0},
		Metadata:  map[string]interface{}{"label": "test", "score": 42},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVecUpsert_NamespaceNotFound(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "nonexistent",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*NamespaceNotFoundError](t, err)
}

func TestVecUpsert_DimensionMismatch(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "vectors", 3)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "vectors",
		ID:        1,
		Vector:    []float32{1.0, 2.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*DimensionMismatchError](t, err)
}

func TestVecUpsert_StorageError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "vectors", 3)

	storage.upsertVectorFn = func(ctx context.Context, namespace string, vec *vector.VectorValue) error {
		return errors.New("disk full")
	}

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "vectors",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*VectorOperationError](t, err)
}

func TestVecUpsert_ServiceClosed(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "vectors", 3)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "vectors",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecUpsert_OtherTenantGetsNotFound(t *testing.T) {
	// newVecSvcWithNamespace only creates the namespace for the system tenant.
	// A different tenant's UpsertVector resolves to their own (non-existent)
	// scoped key → ErrNotFound, not ErrForbidden.
	svc, _ := newVecSvcWithNamespace(t, "tenant-ns", 3)

	ctx := tenant.WithTenantID(context.Background(), "other-tenant")
	resp, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "tenant-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*NamespaceNotFoundError](t, err)
}

// =============================================================================
// GetVector - New coverage paths
// =============================================================================

func TestVecGetVector_WithoutVectorData(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "vectors", 3)

	storage.getVectorFn = func(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
		return &vector.VectorValue{
			ID:        1,
			Embedding: []float32{1.0, 2.0, 3.0},
			Metadata:  map[string]string{"key": "val"},
		}, nil
	}

	resp, err := svc.GetVector(context.Background(), &GetVectorRequest{
		Namespace:       "vectors",
		ID:              1,
		IncludeVector:   false,
		IncludeMetadata: false,
	})
	require.NoError(t, err)
	assert.True(t, resp.Found)
	assert.Nil(t, resp.Vector)
	assert.Nil(t, resp.Metadata)
}

func TestVecGetVector_ServiceClosed(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "vectors", 3)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.GetVector(context.Background(), &GetVectorRequest{
		Namespace: "vectors",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecGetVector_OtherTenantGetsNotFound(t *testing.T) {
	// Attacker uses their own scoped key which has no vectors → ErrNotFound.
	svc, _ := newVecSvcWithNamespace(t, "tenant-ns", 3)

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	resp, err := svc.GetVector(ctx, &GetVectorRequest{
		Namespace: "tenant-ns",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*VectorNotFoundError](t, err)
}

// =============================================================================
// DeleteVector - New coverage paths
// =============================================================================

func TestVecDeleteVector_StorageError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "vectors", 3)

	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		return errors.New("delete error")
	}

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "vectors",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*VectorOperationError](t, err)
}

func TestVecDeleteVector_ServiceClosed(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "vectors", 3)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "vectors",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecDeleteVector_OtherTenantUsesDifferentScopedKey(t *testing.T) {
	// Verify that the storage is called with the attacker's scoped key, NOT the
	// owner's scoped key. The mock captures the namespace argument to verify this.
	svc, storage := newVecSvcWithNamespace(t, "tenant-ns", 3)

	var capturedNS string
	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		capturedNS = namespace
		return nil
	}

	ownerScoped := scopedNamespace(tenantid.System, "tenant-ns")
	attackerScoped := scopedNamespace("attacker-tenant", "tenant-ns")

	ctx := tenant.WithTenantID(context.Background(), "attacker-tenant")
	_, err := svc.DeleteVector(ctx, &DeleteVectorRequest{
		Namespace: "tenant-ns",
		ID:        1,
	})
	require.NoError(t, err)

	// Storage was called with the attacker's own scoped key, not the owner's.
	assert.Equal(t, attackerScoped, capturedNS)
	assert.NotEqual(t, ownerScoped, capturedNS)
}

// =============================================================================
// BatchUpsert - New coverage paths
// =============================================================================

func TestVecBatchUpsert_StorageError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "batch-ns", 3)

	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		return errors.New("batch write failed")
	}

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "batch-ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
		},
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecBatchUpsert_ServiceClosed(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "batch-ns", 3)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "batch-ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
		},
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecBatchUpsert_OtherTenantUsesDifferentScopedKey(t *testing.T) {
	// Verify BatchUpsert resolves the attacker's own scoped namespace key,
	// which does not exist, so the batch is refused and the owner's
	// namespace is never written.
	svc, storage := newVecSvcWithNamespace(t, "tenant-ns", 3)

	var lookedUp string
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		lookedUp = namespace
		return nil, vector.ErrNamespaceNotFound
	}
	written := false
	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		written = true
		return nil
	}

	ownerScoped := scopedNamespace(tenantid.System, "tenant-ns")
	attackerScoped := scopedNamespace("attacker", "tenant-ns")

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	_, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{
		Namespace: "tenant-ns",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0, 2.0, 3.0}}},
	})
	requireErrorAs[*NamespaceNotFoundError](t, err)

	assert.Equal(t, attackerScoped, lookedUp)
	assert.NotEqual(t, ownerScoped, lookedUp)
	assert.False(t, written, "a batch into an unknown namespace is not written")
}

func TestVecBatchUpsert_MultipleVectors(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "batch-ns", 3)

	var capturedCount int
	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		capturedCount = len(vecs)
		return nil
	}

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "batch-ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
			{ID: 2, Vector: []float32{4.0, 5.0, 6.0}},
			{ID: 3, Vector: []float32{7.0, 8.0, 9.0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, 3, resp.InsertedCount)
	assert.Equal(t, 3, capturedCount)
}

// =============================================================================
// SearchSimilar - New coverage paths
// =============================================================================

func TestVecSearchSimilar_NamespaceNotFoundReturnsEmpty(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{
		Namespace:   "nonexistent",
		QueryVector: []float32{1.0, 2.0, 3.0},
		K:           5,
	})
	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Empty(t, resp.Results)
}

func TestVecSearchSimilar_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{
		Namespace:   "ns",
		QueryVector: []float32{1.0},
		K:           5,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecSearchSimilar_OtherTenantGetsEmptyResults(t *testing.T) {
	// SearchSimilar for a different tenant resolves to an empty scoped namespace
	// (no HNSW index, no vectors). The service returns empty results, not an
	// error, to avoid leaking the existence of the owner's namespace.
	svc, _ := newVecSvcWithNamespace(t, "tenant-ns", 3)

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{
		Namespace:   "tenant-ns",
		QueryVector: []float32{1.0, 2.0, 3.0},
		K:           5,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Empty(t, resp.Results, "attacker must not see owner's vectors")
}

// =============================================================================
// SearchByMetadata - New coverage paths
// =============================================================================

func TestVecSearchByMetadata_SuccessWithVectorsAndMetadata(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "meta-ns", 3)

	storage.scanByMultiFiltersFn = func(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{
				ID:        1,
				Embedding: []float32{1.0, 2.0, 3.0},
				Metadata:  map[string]string{"category": "test"},
				Version:   1,
			},
		}, nil
	}

	resp, err := svc.SearchByMetadata(context.Background(), &SearchByMetadataRequest{
		Namespace:       "meta-ns",
		Filters:         map[string]interface{}{"category": "test"},
		IncludeVectors:  true,
		IncludeMetadata: true,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Results, 1)
	assert.Equal(t, []float32{1.0, 2.0, 3.0}, resp.Results[0].Vector)
	assert.Equal(t, "test", resp.Results[0].Metadata["category"])
}

func TestVecSearchByMetadata_StorageError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "meta-ns", 3)

	storage.scanByMultiFiltersFn = func(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return nil, errors.New("scan failed")
	}

	resp, err := svc.SearchByMetadata(context.Background(), &SearchByMetadataRequest{
		Namespace: "meta-ns",
		Filters:   map[string]interface{}{"key": "val"},
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecSearchByMetadata_LimitCapping(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "meta-ns", 3)

	var capturedOpts *vector.ScanOptions
	storage.scanByMultiFiltersFn = func(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		capturedOpts = opts
		return nil, nil
	}

	_, err := svc.SearchByMetadata(context.Background(), &SearchByMetadataRequest{
		Namespace: "meta-ns",
		Filters:   map[string]interface{}{"key": "val"},
		Limit:     5000,
	})
	require.NoError(t, err)
	assert.Equal(t, 1000, capturedOpts.Limit)
}

func TestVecSearchByMetadata_DefaultLimit(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "meta-ns", 3)

	var capturedOpts *vector.ScanOptions
	storage.scanByMultiFiltersFn = func(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		capturedOpts = opts
		return nil, nil
	}

	_, err := svc.SearchByMetadata(context.Background(), &SearchByMetadataRequest{
		Namespace: "meta-ns",
		Filters:   map[string]interface{}{"key": "val"},
		Limit:     0,
	})
	require.NoError(t, err)
	assert.Equal(t, 100, capturedOpts.Limit)
}

func TestVecSearchByMetadata_ServiceClosed(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "meta-ns", 3)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.SearchByMetadata(context.Background(), &SearchByMetadataRequest{
		Namespace: "meta-ns",
		Filters:   map[string]interface{}{"key": "val"},
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecSearchByMetadata_AttackerSeesDifferentScopedNamespace(t *testing.T) {
	// Scoped namespaces guarantee an attacker searching the same logical name
	// resolves a different storage key and receives empty results, not the
	// owner's data.
	svc, _ := newVecSvcWithNamespace(t, "tenant-ns", 3)

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	resp, err := svc.SearchByMetadata(ctx, &SearchByMetadataRequest{
		Namespace: "tenant-ns",
		Filters:   map[string]interface{}{"key": "val"},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Empty(t, resp.Results, "attacker must see no results from owner's namespace")
}

// =============================================================================
// ListVectors - New coverage paths
// =============================================================================

func TestVecListVectors_Success(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "list-ns", 3)

	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return []*vector.VectorValue{
			{ID: 1, Embedding: []float32{1.0, 2.0, 3.0}, Metadata: map[string]string{"k": "v"}, Version: 1},
			{ID: 2, Embedding: []float32{4.0, 5.0, 6.0}, Version: 2},
		}, nil
	}

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace:       "list-ns",
		IncludeVectors:  true,
		IncludeMetadata: true,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Vectors, 2)
	assert.Equal(t, uint64(1), resp.Vectors[0].ID)
	assert.Equal(t, []float32{1.0, 2.0, 3.0}, resp.Vectors[0].Vector)
	assert.Equal(t, "v", resp.Vectors[0].Metadata["k"])
}

func TestVecListVectors_NamespaceNotFound(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "nonexistent",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecListVectors_WithCursor(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "list-ns", 3)

	var capturedOpts *vector.ScanOptions
	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		capturedOpts = opts
		return []*vector.VectorValue{{ID: 3, Version: 1}}, nil
	}

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "list-ns",
		Cursor:    "10",
		Limit:     5,
	})
	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, uint64(10), capturedOpts.FromID)
	assert.Zero(t, capturedOpts.Offset)
}

func TestVecListVectors_InvalidCursor(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "list-ns", 3)

	var capturedOpts *vector.ScanOptions
	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		capturedOpts = opts
		return nil, nil
	}

	_, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "list-ns",
		Cursor:    "invalid",
	})
	requireErrorAs[*InvalidVectorError](t, err)
	assert.Nil(t, capturedOpts, "a malformed cursor must not scan from the start")
}

func TestVecListVectors_LimitDefaults(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "list-ns", 3)

	var capturedOpts *vector.ScanOptions
	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		capturedOpts = opts
		return nil, nil
	}

	_, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "list-ns",
		Limit:     0,
	})
	require.NoError(t, err)
	assert.Equal(t, 101, capturedOpts.Limit)
}

func TestVecListVectors_NextCursor(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "list-ns", 3)

	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		result := make([]*vector.VectorValue, opts.Limit)
		for i := range result {
			result[i] = &vector.VectorValue{ID: uint64(i + 1), Version: 1}
		}
		return result, nil
	}

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "list-ns",
		Limit:     2,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Vectors, 2)
	assert.Equal(t, "3", resp.NextCursor, "the cursor resumes one past the page's last ID")
}

func TestVecListVectors_ScanError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "list-ns", 3)

	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return nil, errors.New("scan failed")
	}

	resp, err := svc.ListVectors(context.Background(), &ListVectorsRequest{
		Namespace: "list-ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecListVectors_AttackerGetsNotFound(t *testing.T) {
	// An attacker using their own tenant context on the same logical namespace
	// gets ErrNotFound because their scoped key has no namespace in storage.
	svc, _ := newVecSvcWithNamespace(t, "tenant-ns", 3)

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	resp, err := svc.ListVectors(ctx, &ListVectorsRequest{
		Namespace: "tenant-ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*NamespaceNotFoundError](t, err)
}

// =============================================================================
// UpdateMetadata - New coverage paths
// =============================================================================

func TestVecUpdateMetadata_ReplaceSuccess(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "meta-ns", 3)

	storage.getVectorFn = func(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
		return &vector.VectorValue{
			ID:        1,
			Embedding: []float32{1.0, 2.0, 3.0},
			Metadata:  map[string]string{"old_key": "old_val"},
			Version:   1,
		}, nil
	}

	resp, err := svc.UpdateMetadata(context.Background(), &UpdateVectorMetadataRequest{
		Namespace:     "meta-ns",
		ID:            1,
		Metadata:      map[string]interface{}{"new_key": "new_val"},
		MergeMetadata: false,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVecUpdateMetadata_MergeWithDeleteKeys(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "meta-ns", 3)

	storage.getVectorFn = func(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
		return &vector.VectorValue{
			ID:        1,
			Embedding: []float32{1.0, 2.0, 3.0},
			Metadata:  map[string]string{"existing": "value", "to_delete": "gone"},
			Version:   1,
		}, nil
	}

	resp, err := svc.UpdateMetadata(context.Background(), &UpdateVectorMetadataRequest{
		Namespace:     "meta-ns",
		ID:            1,
		Metadata:      map[string]interface{}{"new_key": "new_val"},
		MergeMetadata: true,
		DeleteKeys:    []string{"to_delete"},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVecUpdateMetadata_ZeroID(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.UpdateMetadata(context.Background(), &UpdateVectorMetadataRequest{
		Namespace: "ns",
		ID:        0,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecUpdateMetadata_VectorNotFound(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "meta-ns", 3)

	resp, err := svc.UpdateMetadata(context.Background(), &UpdateVectorMetadataRequest{
		Namespace: "meta-ns",
		ID:        999,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// SearchByID - New coverage paths
// =============================================================================

func TestVecSearchByID_ZeroID(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.SearchByID(context.Background(), &SearchByIDRequest{
		Namespace: "ns",
		ID:        0,
		K:         5,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecSearchByID_InvalidK(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.SearchByID(context.Background(), &SearchByIDRequest{
		Namespace: "ns",
		ID:        1,
		K:         0,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecSearchByID_VectorNotFound(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "ns", 3)

	resp, err := svc.SearchByID(context.Background(), &SearchByIDRequest{
		Namespace: "ns",
		ID:        999,
		K:         5,
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecSearchByID_OtherTenantGetsNotFound(t *testing.T) {
	// SearchByID first fetches the source vector. The attacker's scoped
	// namespace has no vectors → ErrNotFound.
	svc, _ := newVecSvcWithNamespace(t, "tenant-ns", 3)

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	resp, err := svc.SearchByID(ctx, &SearchByIDRequest{
		Namespace: "tenant-ns",
		ID:        1,
		K:         5,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*VectorNotFoundError](t, err)
}

// =============================================================================
// BatchDeleteVectors - New coverage paths
// =============================================================================

func TestVecBatchDelete_Success(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "batch-del", 3)

	resp, err := svc.BatchDeleteVectors(context.Background(), &BatchDeleteVectorsRequest{
		Namespace: "batch-del",
		IDs:       []uint64{1, 2, 3},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, 3, resp.DeletedCount)
}

func TestVecBatchDelete_FallbackToIndividual(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "batch-del", 3)

	storage.batchDeleteVectorsFn = func(ctx context.Context, namespace string, ids []uint64) error {
		return errors.New("batch not supported")
	}

	resp, err := svc.BatchDeleteVectors(context.Background(), &BatchDeleteVectorsRequest{
		Namespace: "batch-del",
		IDs:       []uint64{1, 2},
	})
	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, 2, resp.DeletedCount)
}

func TestVecBatchDelete_FallbackPartialFailure(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "batch-del", 3)

	storage.batchDeleteVectorsFn = func(ctx context.Context, namespace string, ids []uint64) error {
		return errors.New("batch not supported")
	}
	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		if id == 2 {
			return errors.New("delete failed for id 2")
		}
		return nil
	}

	resp, err := svc.BatchDeleteVectors(context.Background(), &BatchDeleteVectorsRequest{
		Namespace: "batch-del",
		IDs:       []uint64{1, 2, 3},
	})
	require.NoError(t, err)
	assert.False(t, resp.Success)
	assert.Equal(t, 2, resp.DeletedCount)
	assert.Contains(t, resp.FailedIDs, uint64(2))
}

func TestVecBatchDelete_AttackerUsesDifferentScopedKey(t *testing.T) {
	// Verify BatchDeleteVectors routes to the attacker's own scoped namespace
	// key and NOT to the owner's key.
	svc, storage := newVecSvcWithNamespace(t, "tenant-ns", 3)

	var capturedNS string
	storage.batchDeleteVectorsFn = func(ctx context.Context, namespace string, ids []uint64) error {
		capturedNS = namespace
		return nil
	}

	ownerScoped := scopedNamespace(tenantid.System, "tenant-ns")
	attackerScoped := scopedNamespace("attacker", "tenant-ns")

	ctx := tenant.WithTenantID(context.Background(), "attacker")
	_, err := svc.BatchDeleteVectors(ctx, &BatchDeleteVectorsRequest{
		Namespace: "tenant-ns",
		IDs:       []uint64{1},
	})
	require.NoError(t, err)

	assert.Equal(t, attackerScoped, capturedNS, "storage was called with attacker's scoped key")
	assert.NotEqual(t, ownerScoped, capturedNS, "storage was NOT called with owner's scoped key")
}

// =============================================================================
// GetIndexStats - New coverage paths
// =============================================================================

func TestVecGetIndexStats_Success(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "stats-ns", 128)

	resp, err := svc.GetIndexStats(context.Background(), &GetIndexStatsRequest{
		Namespace: "stats-ns",
	})
	require.NoError(t, err)
	assert.Equal(t, "stats-ns", resp.Namespace)
	assert.Equal(t, "HNSW", resp.IndexType)
	assert.Equal(t, uint32(128), resp.Dimension)
}

func TestVecGetIndexStats_NotFound(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetIndexStats(context.Background(), &GetIndexStatsRequest{
		Namespace: "nonexistent",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecGetIndexStats_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.GetIndexStats(context.Background(), &GetIndexStatsRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// RebuildIndex - New coverage paths
// =============================================================================

func TestVecRebuildIndex_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.RebuildIndex(context.Background(), &RebuildIndexRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecGetRebuildProgress_NotFound(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetRebuildProgress(context.Background(), &GetRebuildProgressRequest{
		Namespace: "nonexistent",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// CompactNamespace - New coverage paths
// =============================================================================

func TestVecCompactNamespace_ServiceClosed(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	resp, err := svc.CompactNamespace(context.Background(), &CompactNamespaceRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVecGetCompactionProgress_NotFound(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetCompactionProgress(context.Background(), &GetCompactionProgressRequest{
		Namespace: "nonexistent",
	})
	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// Tenant Access Validation
// =============================================================================

func TestVecTenantAccess_ScopedNamespacesAreIsolated(t *testing.T) {
	// Verify that two tenants creating the same logical namespace name receive
	// isolated scoped keys: tenant-A's "ns" maps to "A\x1fns" and tenant-B's
	// "ns" maps to "B\x1fns". A lookup by tenant-A does NOT return data for
	// tenant-B even if tenant-B's namespace has TenantID set.
	storage := newMockVectorStorage()
	logger := newMockLogger()

	// Create two namespaces under different tenants using scoped keys.
	scopedA := scopedNamespace("tenant-a", "ns")
	scopedB := scopedNamespace("tenant-b", "ns")

	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      scopedA,
		TenantID:  "tenant-a",
		Dimension: 3,
	}))
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      scopedB,
		TenantID:  "tenant-b",
		Dimension: 3,
	}))

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)
	attachPrefixHomes(t, svc)

	// Tenant-A's lookup succeeds and returns tenant-A's namespace.
	ctxA := tenant.WithTenantID(context.Background(), "tenant-a")
	respA, err := svc.GetNamespaceInfo(ctxA, &GetNamespaceInfoRequest{Namespace: "ns"})
	require.NoError(t, err)
	assert.NotNil(t, respA)

	// Tenant-B's lookup also succeeds and returns tenant-B's own namespace.
	ctxB := tenant.WithTenantID(context.Background(), "tenant-b")
	respB, err := svc.GetNamespaceInfo(ctxB, &GetNamespaceInfoRequest{Namespace: "ns"})
	require.NoError(t, err)
	assert.NotNil(t, respB)

	// A third tenant that never created the namespace gets NotFound, not
	// tenant-A's or tenant-B's namespace.
	ctxC := tenant.WithTenantID(context.Background(), "tenant-c")
	_, err = svc.GetNamespaceInfo(ctxC, &GetNamespaceInfoRequest{Namespace: "ns"})
	require.Error(t, err)
	requireErrorAs[*NamespaceNotFoundError](t, err)
}

func TestVecTenantAccess_MatchingTenant(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "ns", 3)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3, TenantID: "my-tenant"}, nil
	}

	ctx := tenant.WithTenantID(context.Background(), "my-tenant")
	resp, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "ns"})
	require.NoError(t, err)
	assert.NotNil(t, resp)
}

func TestVecTenantAccess_SharedNamespace(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "ns", 3)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3, TenantID: ""}, nil
	}

	ctx := tenant.WithTenantID(context.Background(), "any-tenant")
	resp, err := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "ns"})
	require.NoError(t, err)
	assert.NotNil(t, resp)
}

// =============================================================================
// HybridSearch - New coverage paths
// =============================================================================

func TestVecHybridSearch_NamespaceNotFoundReturnsEmpty(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.HybridSearch(context.Background(), &HybridSearchRequest{
		Namespace:      "nonexistent",
		QueryVector:    []float32{1.0, 2.0, 3.0},
		K:              5,
		MetadataFilter: map[string]interface{}{"category": "test"},
	})
	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Empty(t, resp.Results)
}

// =============================================================================
// WithHNSWIndexFactory Test
// =============================================================================

func TestVecWithHNSWIndexFactory(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger, WithHNSWIndexFactory(nil))
	require.NoError(t, err)
	assert.NotNil(t, svc)
}

// =============================================================================
// Closed State Error Type Validation
// =============================================================================

func TestVecClosedState_AllOperationsReturnProperError(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	concreteSvc := svc.(*vectorService)
	concreteSvc.mu.Lock()
	concreteSvc.closed = true
	concreteSvc.mu.Unlock()

	// Verify multiple operations all return errors when closed
	_, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "ns", Dimension: 128,
	})
	require.Error(t, err)
	requireErrorAs[*VectorServiceClosedError](t, err)

	_, err = svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "ns", ID: 1, Vector: []float32{1.0},
	})
	require.Error(t, err)
	requireErrorAs[*VectorServiceClosedError](t, err)

	_, err = svc.GetVector(context.Background(), &GetVectorRequest{
		Namespace: "ns", ID: 1,
	})
	require.Error(t, err)
	requireErrorAs[*VectorServiceClosedError](t, err)

	_, err = svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "ns", ID: 1,
	})
	require.Error(t, err)
	requireErrorAs[*VectorServiceClosedError](t, err)

	_, err = svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "ns",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0}}},
	})
	require.Error(t, err)
	requireErrorAs[*VectorServiceClosedError](t, err)
}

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

// vector_restart_test.go pins the restart and snapshot-install acceptance
// criteria for Lane 1B (docs/vectors/engineering.md, "Target: acceptance
// tests (lane 1B)", items 1 and 2): vectors stay searchable after a restart,
// and the namespace's own configured distance metric -- not a hardcoded one
// -- is what ranks the results. Both tests drive the real PebbleDB-backed
// vector.Storage, not a mock, because the defect they pin (loadNamespaces
// pre-registering a blank L2 index that blocks ensureHNSWIndex's rebuild
// branch forever) only reproduces against a store that genuinely persists
// across a close/reopen.

// seedCosineNamespace creates namespace "ns" with the COSINE metric and
// upserts two vectors chosen so that L2 and cosine distance DISAGREE on
// which one is nearer to the query [1, 0]:
//
//   - id 1 = [100, 0]: identical direction to the query (cosine distance 0)
//     but far away in L2 (distance 99).
//   - id 2 = [0, 1]:   orthogonal to the query (cosine distance maximal) but
//     close in L2 (distance sqrt(2)).
//
// Under the namespace's configured COSINE metric, id 1 must rank first.
// Under the hardcoded L2 metric the defect falls back to, id 2 would rank
// first instead -- so a test asserting the id-1-first ranking fails loudly,
// rather than vacuously, if the metric is ever discarded again.
func seedCosineNamespace(t *testing.T, ctx context.Context, svc VectorService) {
	t.Helper()

	if _, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace:      "ns",
		Dimension:      2,
		DistanceMetric: "COSINE",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}

	if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "ns",
		ID:        1,
		Vector:    []float32{100, 0},
	}); err != nil {
		t.Fatalf("UpsertVector(1): %v", err)
	}
	if _, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "ns",
		ID:        2,
		Vector:    []float32{0, 1},
	}); err != nil {
		t.Fatalf("UpsertVector(2): %v", err)
	}
}

// assertCosineRanking searches "ns" for the query [1, 0] and asserts both
// vectors come back with id 1 (the cosine-nearest one) ranked first. This is
// the one assertion that distinguishes "the index exists and has data" from
// "the index uses the namespace's own metric".
func assertCosineRanking(t *testing.T, ctx context.Context, svc VectorService) {
	t.Helper()

	resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{
		Namespace:   "ns",
		QueryVector: []float32{1, 0},
		K:           2,
	})
	if err != nil {
		t.Fatalf("SearchSimilar: %v", err)
	}
	if len(resp.Results) != 2 {
		t.Fatalf("expected 2 results, got %d (%+v)", len(resp.Results), resp.Results)
	}
	if resp.Results[0].ID != 1 {
		t.Fatalf("expected id 1 (cosine-nearest to [1,0]) ranked first, got id %d first -- "+
			"the index is not using the namespace's COSINE metric", resp.Results[0].ID)
	}
	if resp.Results[1].ID != 2 {
		t.Fatalf("expected id 2 ranked second, got id %d", resp.Results[1].ID)
	}
}

// TestVectorService_RestartPreservesConfiguredMetric is acceptance test 1
// and 2 from docs/vectors/engineering.md's lane-1B list: upsert, restart,
// search returns the same top-k, ranked by the namespace's own metric.
//
// Before the fix, loadNamespaces pre-registered a blank hnsw.L2Distance
// index for "ns" the moment the second service opened, which permanently
// satisfied ensureHNSWIndex's "already exists" check -- so the rebuild
// branch that reads the namespace's real COSINE metric from storage never
// ran, and the reopened index additionally held no vectors at all.
func TestVectorService_RestartPreservesConfiguredMetric(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	store1 := newRestartVectorStorage(t, dir)
	svc1, err := NewVectorService(store1, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	seedCosineNamespace(t, ctx, svc1)

	// Confirm the metric already works pre-restart, so a later failure can
	// only be attributed to the restart path, not to namespace creation.
	assertCosineRanking(t, ctx, svc1)

	if err := store1.Close(); err != nil {
		t.Fatalf("store1.Close: %v", err)
	}

	// "Restart": reopen the same on-disk store and construct a brand-new
	// service over it, exactly as a process restart does in
	// pkg/server/lifecycle.
	store2 := newRestartVectorStorage(t, dir)
	defer func() { _ = store2.Close() }()

	svc2, err := NewVectorService(store2, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService after restart: %v", err)
	}

	assertCosineRanking(t, ctx, svc2)
}

// TestVectorService_SnapshotInstallPreservesConfiguredMetric is acceptance
// test 4 from the same list, adapted to this service's node-local store: a
// replica that never ran CreateNamespace/UpsertVector itself, but receives
// the fully-populated store -- here, a filesystem copy of the Pebble
// directory, standing in for whatever out-of-band mechanism installs a
// snapshot onto a new or catching-up node -- must serve the same ranked
// results the originating node would, without a caller-triggered rebuild.
//
// This exercises the identical loadNamespaces code path as the restart test
// above (construction time, reading whatever the store already holds), so
// the same defect -- and the same fix -- covers both.
func TestVectorService_SnapshotInstallPreservesConfiguredMetric(t *testing.T) {
	srcDir := t.TempDir()
	ctx := context.Background()

	srcStore := newRestartVectorStorage(t, srcDir)
	srcSvc, err := NewVectorService(srcStore, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	seedCosineNamespace(t, ctx, srcSvc)
	assertCosineRanking(t, ctx, srcSvc)

	if err := srcStore.Close(); err != nil {
		t.Fatalf("srcStore.Close: %v", err)
	}

	// "Snapshot install": materialize the fully-populated store under a new
	// directory before any service ever opens it there, exactly as a
	// replica that joins after the data already exists would receive it.
	dstDir := filepath.Join(t.TempDir(), "installed")
	if err := os.CopyFS(dstDir, os.DirFS(srcDir)); err != nil {
		t.Fatalf("copy snapshot directory: %v", err)
	}

	dstStore := newRestartVectorStorage(t, dstDir)
	defer func() { _ = dstStore.Close() }()

	dstSvc, err := NewVectorService(dstStore, newVecTestLogger())
	if err != nil {
		t.Fatalf("NewVectorService over installed snapshot: %v", err)
	}

	assertCosineRanking(t, ctx, dstSvc)
}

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

// TestWithRaftNode tests the WithRaftNode option.
func TestWithRaftNode(t *testing.T) {
	vs := &vectorService{}

	// Verify initial state
	if vs.raftNode != nil {
		t.Error("expected raftNode to be nil initially")
	}

	// Apply option with nil (should not panic)
	opt := WithRaftNode(nil)
	opt(vs)

	// raftNode should still be nil
	if vs.raftNode != nil {
		t.Error("expected raftNode to be nil after applying nil")
	}
}

// TestWithVectorShardID tests the WithVectorShardID option.
func TestWithVectorShardID(t *testing.T) {
	tests := []struct {
		name    string
		shardID uint64
	}{
		{
			name:    "default shard ID",
			shardID: 2,
		},
		{
			name:    "custom shard ID",
			shardID: 5,
		},
		{
			name:    "zero shard ID",
			shardID: 0,
		},
		{
			name:    "large shard ID",
			shardID: 999999,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vs := &vectorService{}
			opt := WithVectorShardID(tt.shardID)
			opt(vs)

			if vs.shardID != tt.shardID {
				t.Errorf("expected shardID %d, got %d", tt.shardID, vs.shardID)
			}
		})
	}
}

// TestWithNodeID tests the WithNodeID option.
func TestWithNodeID(t *testing.T) {
	tests := []struct {
		name   string
		nodeID string
	}{
		{
			name:   "empty node ID",
			nodeID: "",
		},
		{
			name:   "simple node ID",
			nodeID: "node-1",
		},
		{
			name:   "UUID node ID",
			nodeID: "550e8400-e29b-41d4-a716-446655440000",
		},
		{
			name:   "complex node ID",
			nodeID: "cluster-prod-region-us-east-1-node-42",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vs := &vectorService{}
			opt := WithNodeID(tt.nodeID)
			opt(vs)

			if vs.nodeID != tt.nodeID {
				t.Errorf("expected nodeID '%s', got '%s'", tt.nodeID, vs.nodeID)
			}
		})
	}
}

// TestVectorServiceOptionChaining tests applying multiple options.
func TestVectorServiceOptionChaining(t *testing.T) {
	vs := &vectorService{}

	opts := []VectorServiceOption{
		WithVectorShardID(10),
		WithNodeID("test-node"),
	}

	for _, opt := range opts {
		opt(vs)
	}

	if vs.shardID != 10 {
		t.Errorf("expected shardID 10, got %d", vs.shardID)
	}
	if vs.nodeID != "test-node" {
		t.Errorf("expected nodeID 'test-node', got '%s'", vs.nodeID)
	}
}

// TestVectorServiceOptionOverwriting tests that later options overwrite earlier ones.
func TestVectorServiceOptionOverwriting(t *testing.T) {
	vs := &vectorService{}

	// Apply first shardID
	WithVectorShardID(5)(vs)
	if vs.shardID != 5 {
		t.Errorf("expected shardID 5, got %d", vs.shardID)
	}

	// Apply second shardID (should overwrite)
	WithVectorShardID(10)(vs)
	if vs.shardID != 10 {
		t.Errorf("expected shardID 10 after overwrite, got %d", vs.shardID)
	}
}
