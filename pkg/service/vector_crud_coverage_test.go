//go:build raft && qrdb_vector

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
	"fmt"
	"math"
	"runtime"
	"sync"
	"testing"
	"time"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// =============================================================================
// CreateNamespace - Raft Mode Coverage
// =============================================================================

func TestVectorCRUD_CreateNamespace_RaftSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	// Namespace does not exist yet (GetNamespaceInfo returns error)
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace:      "raft-ns",
		Dimension:      128,
		DistanceMetric: "COSINE",
		IndexType:      "HNSW",
		Metadata:       map[string]interface{}{"owner": "test"},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, "raft-ns", resp.Namespace)
	assert.Equal(t, uint32(128), resp.Dimension)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorCRUD_CreateNamespace_RaftDefaultMetricAndType(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	// Empty DistanceMetric and IndexType should use defaults
	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "default-ns",
		Dimension: 64,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_CreateNamespace_RaftProposalError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return errors.New("raft unavailable")
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "fail-ns",
		Dimension: 64,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*ProposeError](t, err)
}

func TestVectorCRUD_CreateNamespace_AlreadyExistsReturnsError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "existing-ns", 128)

	// GetNamespaceInfo returns success (namespace exists)
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:      "existing-ns",
			Dimension: 128,
		}, nil
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "existing-ns",
		Dimension: 128,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*NamespaceExistsError](t, err)
}

func TestVectorCRUD_CreateNamespace_RaftWithNilMetadata(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	// Nil metadata should not panic
	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "no-meta-ns",
		Dimension: 32,
		Metadata:  nil,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// DeleteNamespace - Raft Mode and Error Coverage
// =============================================================================

func TestVectorCRUD_DeleteNamespace_RaftSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	scoped := scopedNamespace(tenantid.System, "to-delete")

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: scoped, Dimension: 64, VectorCount: 10},
		}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		if namespace == scoped {
			return &vector.NamespaceInfo{
				Name:        scoped,
				Dimension:   64,
				VectorCount: 10,
			}, nil
		}
		return nil, vector.ErrNamespaceNotFound
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "to-delete",
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, uint64(10), resp.VectorsDeleted)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorCRUD_DeleteNamespace_RaftProposalError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return errors.New("raft down")
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", VectorCount: 5}, nil
	}

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*ProposeError](t, err)
}

func TestVectorCRUD_DeleteNamespace_GetNamespaceInfoFails(t *testing.T) {
	// When GetNamespaceInfo fails, vectorsDeleted should be 0
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, errors.New("storage error")
	}

	storage.deleteNamespaceFn = func(ctx context.Context, namespace string) error {
		return nil
	}

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "unknown-ns",
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, uint64(0), resp.VectorsDeleted)
}

func TestVectorCRUD_DeleteNamespace_StorageDeleteError(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", VectorCount: 3}, nil
	}

	storage.deleteNamespaceFn = func(ctx context.Context, namespace string) error {
		return errors.New("permission denied")
	}

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*VectorOperationError](t, err)
}

// =============================================================================
// UpsertVector - Raft Mode and HNSW Insert Error Coverage
// =============================================================================

func TestVectorCRUD_UpsertVector_RaftSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	scopedUpsert := scopedNamespace(tenantid.System, "upsert-ns")

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: scopedUpsert, Dimension: 3, DistanceMetric: "L2", IndexType: "HNSW"},
		}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		if namespace == scopedUpsert {
			return &vector.NamespaceInfo{Name: scopedUpsert, Dimension: 3}, nil
		}
		return nil, vector.ErrNamespaceNotFound
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "upsert-ns",
		ID:        42,
		Vector:    []float32{1.0, 2.0, 3.0},
		Metadata:  map[string]interface{}{"tag": "test"},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, uint64(42), resp.ID)
	assert.Equal(t, uint64(1), resp.Version)
}

func TestVectorCRUD_UpsertVector_RaftProposalError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return errors.New("raft timeout")
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*ProposeError](t, err)
}

func TestVectorCRUD_UpsertVector_HNSWInsertErrorNonRaft(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "hnsw-ns", 3)

	storage.upsertVectorFn = func(ctx context.Context, namespace string, vec *vector.VectorValue) error {
		return nil
	}

	// Inject a mock HNSW index that fails on insert
	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["hnsw-ns"] = &coverageMockHNSWIndex{
		insertFn: func(id uint64, vec []float32) error {
			return errors.New("hnsw insert failed")
		},
	}
	concreteSvc.indexMu.Unlock()

	// Should still succeed - HNSW insert error is logged as warning, not returned
	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "hnsw-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_UpsertVector_DimensionZeroAllowsAnyLength(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "flex-ns", Dimension: 0}, nil
	}

	storage.upsertVectorFn = func(ctx context.Context, namespace string, vec *vector.VectorValue) error {
		return nil
	}

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "flex-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0, 4.0, 5.0},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// DeleteVector - Raft Mode and HNSW Delete Error Coverage
// =============================================================================

func TestVectorCRUD_DeleteVector_RaftSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "del-ns", Dimension: 3},
		}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "del-ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "del-ns",
		ID:        99,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorCRUD_DeleteVector_RaftProposalError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return errors.New("raft leader lost")
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "ns",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*ProposeError](t, err)
}

func TestVectorCRUD_DeleteVector_RaftWithHNSWDeleteError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["ns"] = &coverageMockHNSWIndex{
		deleteFn: func(id uint64) error {
			return errors.New("hnsw delete failed")
		},
	}
	concreteSvc.indexMu.Unlock()

	// Should still succeed - HNSW delete error is only a warning
	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "ns",
		ID:        1,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_DeleteVector_NonRaftWithHNSWDeleteError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "del-ns", 3)

	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		return nil
	}

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["del-ns"] = &coverageMockHNSWIndex{
		deleteFn: func(id uint64) error {
			return errors.New("hnsw internal error")
		},
	}
	concreteSvc.indexMu.Unlock()

	// Should still succeed - HNSW delete error is logged as warning
	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "del-ns",
		ID:        1,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_DeleteVector_NonRaftSuccessWithIndex(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "del-ns", 3)

	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		return nil
	}

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["del-ns"] = &coverageMockHNSWIndex{
		deleteFn: func(id uint64) error {
			return nil
		},
	}
	concreteSvc.indexMu.Unlock()

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "del-ns",
		ID:        5,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// BatchUpsert - Raft Mode and HNSW Insert Error Coverage
// =============================================================================

func TestVectorCRUD_BatchUpsert_RaftSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "batch-ns", Dimension: 3},
		}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "batch-ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "batch-ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
			{ID: 2, Vector: []float32{4.0, 5.0, 6.0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, 2, resp.InsertedCount)
	assert.Len(t, resp.IDs, 2)
	assert.Len(t, resp.Versions, 2)
}

func TestVectorCRUD_BatchUpsert_RaftProposalError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return errors.New("raft quorum lost")
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "ns",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0, 2.0, 3.0}}},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*ProposeError](t, err)
}

func TestVectorCRUD_BatchUpsert_RaftWithHNSWInsertError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["ns"] = &coverageMockHNSWIndex{
		insertFn: func(id uint64, vec []float32) error {
			return errors.New("hnsw insert capacity exceeded")
		},
	}
	concreteSvc.indexMu.Unlock()

	// Should still succeed - HNSW insert errors are just warnings in raft mode
	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
			{ID: 2, Vector: []float32{4.0, 5.0, 6.0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, 2, resp.InsertedCount)
}

func TestVectorCRUD_BatchUpsert_NonRaftWithHNSWInsertError(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "batch-ns", 3)

	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		return nil
	}

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["batch-ns"] = &coverageMockHNSWIndex{
		insertFn: func(id uint64, vec []float32) error {
			return errors.New("hnsw dimension mismatch")
		},
	}
	concreteSvc.indexMu.Unlock()

	// Should still succeed - HNSW insert errors are just warnings
	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "batch-ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_BatchUpsert_NonRaftWithHNSWInsertSuccess(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "batch-ns", 3)

	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		return nil
	}

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["batch-ns"] = &coverageMockHNSWIndex{
		insertFn: func(id uint64, vec []float32) error {
			return nil
		},
	}
	concreteSvc.indexMu.Unlock()

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "batch-ns",
		Vectors: []*VectorData{
			{ID: 10, Vector: []float32{1.0, 2.0, 3.0}},
			{ID: 20, Vector: []float32{4.0, 5.0, 6.0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, 2, resp.InsertedCount)
}

// =============================================================================
// loadNamespaces - Index Creation Error Coverage
// =============================================================================

func TestVectorCRUD_LoadNamespaces_MultipleNamespacesSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "ns-1", Dimension: 3, VectorCount: 5},
			{Name: "ns-2", Dimension: 128, VectorCount: 10},
		}, nil
	}
	// loadNamespaces now builds each namespace's real index through
	// ensureHNSWIndex -- reading its geometry back and scanning its
	// vectors -- rather than pre-registering a blank placeholder, so the
	// mock must answer both calls for the index to be created at all.
	storage.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
		switch ns {
		case "ns-1":
			return &vector.NamespaceInfo{Name: "ns-1", Dimension: 3, VectorCount: 5}, nil
		case "ns-2":
			return &vector.NamespaceInfo{Name: "ns-2", Dimension: 128, VectorCount: 10}, nil
		default:
			return nil, vector.ErrNamespaceNotFound
		}
	}
	storage.scanNamespaceFn = func(_ context.Context, _ string, _ *vector.ScanOptions) ([]*vector.VectorValue, error) {
		return nil, nil
	}

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.RLock()
	assert.Equal(t, 2, len(concreteSvc.hnswIndexes))
	concreteSvc.indexMu.RUnlock()
}

func TestVectorCRUD_LoadNamespaces_ListNamespacesError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return nil, errors.New("storage unavailable")
	}

	svc, err := NewVectorService(storage, logger)
	require.Error(t, err)
	assert.Nil(t, svc)

	requireErrorAs[*VectorOperationError](t, err)
}

func TestVectorCRUD_LoadNamespaces_EmptyNamespaceList(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.RLock()
	assert.Equal(t, 0, len(concreteSvc.hnswIndexes))
	concreteSvc.indexMu.RUnlock()
}

// =============================================================================
// Validate Functions - Uncovered Branches
// =============================================================================

func TestVectorCRUD_ValidateCreateNamespaceRequest_NilRequest(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.CreateNamespace(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateCreateNamespaceRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "",
		Dimension: 128,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateCreateNamespaceRequest_ZeroDimension(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "valid-ns",
		Dimension: 0,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateUpsertVectorRequest_NilRequest(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.UpsertVector(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateUpsertVectorRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "",
		ID:        1,
		Vector:    []float32{1.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateUpsertVectorRequest_ZeroID(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "ns",
		ID:        0,
		Vector:    []float32{1.0},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateUpsertVectorRequest_EmptyVector(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "ns",
		ID:        1,
		Vector:    []float32{},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateGetVectorRequest_NilRequest(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetVector(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateGetVectorRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetVector(context.Background(), &GetVectorRequest{
		Namespace: "",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateGetVectorRequest_ZeroID(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.GetVector(context.Background(), &GetVectorRequest{
		Namespace: "ns",
		ID:        0,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateDeleteVectorRequest_NilRequest(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.DeleteVector(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateDeleteVectorRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "",
		ID:        1,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateDeleteVectorRequest_ZeroID(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "ns",
		ID:        0,
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateBatchUpsertRequest_NilRequest(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.BatchUpsert(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateBatchUpsertRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0}}},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateBatchUpsertRequest_EmptyVectors(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "ns",
		Vectors:   []*VectorData{},
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateCompactNamespaceRequest_NilRequest(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "compact-ns", 3)

	resp, err := svc.CompactNamespace(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateCompactNamespaceRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newVecSvcWithNamespace(t, "compact-ns", 3)

	resp, err := svc.CompactNamespace(context.Background(), &CompactNamespaceRequest{
		Namespace: "",
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

// =============================================================================
// DeleteNamespace - Validation Coverage
// =============================================================================

func TestVectorCRUD_ValidateDeleteNamespaceRequest_NilRequest(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.DeleteNamespace(context.Background(), nil)
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorCRUD_ValidateDeleteNamespaceRequest_EmptyNamespace(t *testing.T) {
	svc, _ := newBasicVecSvc(t)

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "",
	})
	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

// =============================================================================
// Raft Mode - UpsertVector with ensureHNSWIndex Failure
// =============================================================================

func TestVectorCRUD_UpsertVector_RaftEnsureHNSWIndexFailure(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	// GetNamespaceInfo returns an error for the ensureHNSWIndex call
	// but succeeds for the dimension check call
	callCount := 0
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		callCount++
		if callCount <= 2 {
			return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
		}
		return nil, errors.New("namespace info unavailable")
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	// Should still succeed - ensureHNSWIndex failure only logs a warning
	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// Raft Mode - BatchUpsert with ensureHNSWIndex Failure
// =============================================================================

func TestVectorCRUD_BatchUpsert_RaftEnsureHNSWIndexFailure(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	// The batch's own dimension check reads the namespace; the index the
	// write then ensures cannot read it.
	infoCalls := 0
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		infoCalls++
		if infoCalls == 1 {
			return &vector.NamespaceInfo{Name: namespace, Dimension: 3}, nil
		}
		return nil, errors.New("namespace info unavailable")
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	// Should still succeed - ensureHNSWIndex failure only logs a warning
	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "ns",
		Vectors: []*VectorData{
			{ID: 1, Vector: []float32{1.0, 2.0, 3.0}},
		},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// Tenant Access - Coverage for CRUD operations with tenant context
// =============================================================================

func TestVectorCRUD_CreateNamespace_TenantAccessAllowed(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		return nil
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "system-ns",
		Dimension: 64,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_DeleteNamespace_TenantContextNoRestriction(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:     "tenant-ns",
			TenantID: "owner-tenant",
		}, nil
	}

	storage.deleteNamespaceFn = func(ctx context.Context, namespace string) error {
		return nil
	}

	resp, err := svc.DeleteNamespace(context.Background(), &DeleteNamespaceRequest{
		Namespace: "tenant-ns",
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// CreateNamespace - Non-Raft with metadata and nil metadata
// =============================================================================

func TestVectorCRUD_CreateNamespace_NonRaftNilMetadata(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		return nil
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "no-meta",
		Dimension: 32,
		Metadata:  nil,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_CreateNamespace_NonRaftWithMetadata(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}

	var capturedInfo *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		capturedInfo = info
		return nil
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "meta-ns",
		Dimension: 32,
		Metadata:  map[string]interface{}{"env": "test", "version": 2},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
	require.NotNil(t, capturedInfo)
	assert.Equal(t, "test", capturedInfo.Metadata["env"])
	assert.Equal(t, "2", capturedInfo.Metadata["version"])
}

// =============================================================================
// Raft UpsertVector - HNSW Index Insert Error After Raft Success
// =============================================================================

func TestVectorCRUD_UpsertVector_RaftHNSWIndexInsertError(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{
			{Name: "upsert-ns", Dimension: 3},
		}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "upsert-ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["upsert-ns"] = &coverageMockHNSWIndex{
		insertFn: func(id uint64, vec []float32) error {
			return errors.New("hnsw capacity exceeded")
		},
	}
	concreteSvc.indexMu.Unlock()

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "upsert-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// Raft DeleteVector - With HNSW Index Present (Success Path)
// =============================================================================

func TestVectorCRUD_DeleteVector_RaftWithHNSWIndexSuccess(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return []vector.NamespaceInfo{}, nil
	}

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "ns", Dimension: 3}, nil
	}

	mockRaft := &mockRaftNode{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) error {
			return nil
		},
	}

	svc, err := NewVectorService(storage, logger, WithRaftNode(mockRaft), WithNodeID("node-1"))
	require.NoError(t, err)

	concreteSvc := svc.(*vectorService)
	concreteSvc.indexMu.Lock()
	concreteSvc.hnswIndexes["ns"] = &coverageMockHNSWIndex{
		deleteFn: func(id uint64) error {
			return nil
		},
	}
	concreteSvc.indexMu.Unlock()

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "ns",
		ID:        42,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// Tenant context for operations that use validateTenantAccess
// =============================================================================

func TestVectorCRUD_UpsertVector_TenantMatchAllowed(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "tenant-ns", 3)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:      "tenant-ns",
			Dimension: 3,
			TenantID:  "my-tenant",
		}, nil
	}

	storage.upsertVectorFn = func(ctx context.Context, namespace string, vec *vector.VectorValue) error {
		return nil
	}

	ctx := tenant.WithTenantID(context.Background(), "my-tenant")
	resp, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "tenant-ns",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_DeleteVector_TenantMatchAllowed(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "tenant-ns", 3)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:      "tenant-ns",
			Dimension: 3,
			TenantID:  "my-tenant",
		}, nil
	}

	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		return nil
	}

	ctx := tenant.WithTenantID(context.Background(), "my-tenant")
	resp, err := svc.DeleteVector(ctx, &DeleteVectorRequest{
		Namespace: "tenant-ns",
		ID:        1,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_BatchUpsert_TenantMatchAllowed(t *testing.T) {
	svc, storage := newVecSvcWithNamespace(t, "tenant-ns", 3)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:      "tenant-ns",
			Dimension: 3,
			TenantID:  "my-tenant",
		}, nil
	}

	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		return nil
	}

	ctx := tenant.WithTenantID(context.Background(), "my-tenant")
	resp, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{
		Namespace: "tenant-ns",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0, 2.0, 3.0}}},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

// =============================================================================
// Non-Raft HNSW Index Interaction Coverage (when no index exists)
// =============================================================================

func TestVectorCRUD_UpsertVector_NonRaftNoIndex(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "no-idx", Dimension: 2}, nil
	}

	storage.upsertVectorFn = func(ctx context.Context, namespace string, vec *vector.VectorValue) error {
		return nil
	}

	resp, err := svc.UpsertVector(context.Background(), &UpsertVectorRequest{
		Namespace: "no-idx",
		ID:        1,
		Vector:    []float32{1.0, 2.0},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_DeleteVector_NonRaftNoIndex(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "no-idx", Dimension: 2}, nil
	}

	storage.deleteVectorFn = func(ctx context.Context, namespace string, id uint64) error {
		return nil
	}

	resp, err := svc.DeleteVector(context.Background(), &DeleteVectorRequest{
		Namespace: "no-idx",
		ID:        1,
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
}

func TestVectorCRUD_BatchUpsert_NonRaftNoIndex(t *testing.T) {
	svc, storage := newBasicVecSvc(t)

	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{Name: "no-idx", Dimension: 2}, nil
	}

	storage.batchUpsertVectorsFn = func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
		return nil
	}

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{
		Namespace: "no-idx",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0, 2.0}}},
	})
	require.NoError(t, err)
	assert.True(t, resp.Success)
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

// vector_metric_index_test.go holds the pkg/service vector tests that build,
// fill and search a real namespace index. Without qrdb_vector,
// pkg/vector/hnsw compiles only its stubs, which refuse every index with
// "vector support not compiled", so these tests run only with the tag (as
// CI and the Makefile do).

func TestNewNamespaceIndex_BuildsForStoredMetric(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)

	idx, err := vs.newNamespaceIndex(&vector.NamespaceInfo{Name: "ns", Dimension: 2, DistanceMetric: "MANHATTAN"}, nil)
	require.NoError(t, err)
	require.NoError(t, idx.Insert(1, []float32{0, 0}))
	require.NoError(t, idx.Insert(2, []float32{3, 4}))

	hits, err := idx.Search([]float32{0, 0}, 2)
	require.NoError(t, err)
	require.Len(t, hits, 2)
	assert.Equal(t, uint64(1), hits[0].ID)
	assert.InDelta(t, 7.0, hits[1].Distance, 1e-6, "Manhattan distance of (3,4) from the origin")
}

func TestVecCreateNamespace_ManhattanAccepted(t *testing.T) {
	svc, storage := newBasicVecSvc(t)
	var createdInfo *vector.NamespaceInfo
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		createdInfo = info
		return nil
	}

	_, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace:      "manhattan-ns",
		Dimension:      4,
		DistanceMetric: "MANHATTAN",
	})

	require.NoError(t, err)
	require.NotNil(t, createdInfo)
	assert.Equal(t, "MANHATTAN", createdInfo.DistanceMetric)
}

func TestNewNamespaceIndex_FlatSearchesExactly(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)

	idx, err := vs.newNamespaceIndex(&vector.NamespaceInfo{Name: "ns", Dimension: 2, DistanceMetric: "L2", IndexType: "flat"}, nil)
	require.NoError(t, err)
	require.IsType(t, &liveIndexAdapter{}, idx)

	_, err = idx.Search([]float32{0, 0}, 1)
	require.ErrorIs(t, err, hnsw.ErrEmptyIndex, "an empty FLAT index answers as an empty HNSW one")

	require.NoError(t, idx.Insert(1, []float32{0, 0}))
	require.NoError(t, idx.Insert(2, []float32{3, 4}))
	require.NoError(t, idx.Insert(2, []float32{6, 8}), "a second insert of an id replaces it")
	assert.Equal(t, int64(2), idx.Count())

	hits, err := idx.Search([]float32{6, 8}, 2)
	require.NoError(t, err)
	require.Len(t, hits, 2)
	assert.Equal(t, uint64(2), hits[0].ID)
	assert.Equal(t, uint64(1), hits[1].ID)

	require.NoError(t, idx.Delete(2))
	assert.Equal(t, int64(1), idx.Count())
	stats := idx.GetStats()
	assert.Equal(t, int64(1), stats.NodeCount)
	assert.Equal(t, 2, stats.Dimensions)
}

func TestNewNamespaceIndex_IVFRefusesSearchUntilTrained(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)
	info := &vector.NamespaceInfo{
		Name:           scopedNamespace("acme", "docs"),
		Dimension:      2,
		DistanceMetric: "L2",
		IndexType:      "IVF_FLAT",
		IndexConfig:    map[string]string{"num_centroids": "2"},
	}

	idx, err := vs.newNamespaceIndex(info, nil)
	require.NoError(t, err)
	require.NoError(t, idx.Insert(1, []float32{0, 0}))

	_, err = idx.Search([]float32{0, 0}, 1)
	untrained := requireErrorAs[*VectorIndexUntrainedError](t, err)
	assert.Equal(t, "docs", untrained.Namespace, "the error names the logical namespace, not the tenant-scoped key")

	require.NoError(t, idx.Insert(2, []float32{10, 10}))
	require.NoError(t, idx.Insert(3, []float32{9, 9}))
	hits, err := idx.Search([]float32{10, 10}, 2)
	require.NoError(t, err)
	require.Len(t, hits, 2)
	assert.Equal(t, uint64(2), hits[0].ID)
	assert.Equal(t, uint64(3), hits[1].ID)
}

func TestNewNamespaceIndex_ManhattanOnLiveTypes(t *testing.T) {
	svc, _ := newBasicVecSvc(t)
	vs := svc.(*vectorService)

	// From the origin, (5,0) is nearer by L1 (5 < 6) and (3,3) by L2
	// (4.24 < 5): the first hit says which metric ranked them.
	for _, indexType := range []string{"FLAT", "IVF_FLAT"} {
		info := &vector.NamespaceInfo{
			Name:           "ns",
			Dimension:      2,
			DistanceMetric: "MANHATTAN",
			IndexType:      indexType,
			IndexConfig:    map[string]string{"num_centroids": "1"},
		}
		idx, err := vs.newNamespaceIndex(info, nil)
		require.NoError(t, err, indexType)
		require.NoError(t, idx.Insert(1, []float32{3, 3}))
		require.NoError(t, idx.Insert(2, []float32{5, 0}))

		hits, err := idx.Search([]float32{0, 0}, 2)
		require.NoError(t, err, indexType)
		require.Len(t, hits, 2, indexType)
		assert.Equal(t, uint64(2), hits[0].ID, "%s ranks by Manhattan distance", indexType)
		assert.InDelta(t, 5, hits[0].Distance, 1e-6, indexType)
	}
}

func TestVectorService_SupportedStoredGeometryStillSearches(t *testing.T) {
	dir := t.TempDir()
	seedStoredGeometry(t, dir, "legacy", "L2", "HNSW")
	svc := reopenVectorService(t, dir)

	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{Namespace: "legacy", QueryVector: []float32{1, 0}, K: 1})
	if err != nil {
		t.Fatalf("SearchSimilar: %v", err)
	}
	if len(resp.Results) != 1 || resp.Results[0].ID != 1 {
		t.Fatalf("SearchSimilar = %+v, want vector 1", resp.Results)
	}
}

func TestPerformIndexRebuild_PagesEveryVectorOnce(t *testing.T) {
	for name, ids := range map[string][]uint64{
		"pages":     listCursorIDs(),
		"maxUint64": {1, math.MaxUint64},
	} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newListCursorService(t, "docs", ids)
			ns := scopedNamespace(tenantid.System, "docs")
			job := &RebuildJobState{JobID: "rebuild-" + name, Namespace: ns, InProgress: true, StartedAt: time.Now()}
			svc.jobMu.Lock()
			svc.rebuildJobs[job.JobID] = job
			svc.jobMu.Unlock()

			require.NoError(t, svc.performIndexRebuild(context.Background(), job.JobID, ns, nil))

			job.mu.RLock()
			defer job.mu.RUnlock()
			require.Equal(t, uint64(len(ids)), job.VectorsProcessed)
		})
	}
}

func TestVecSearchSimilar_FlatAndIVFNamespaces(t *testing.T) {
	for _, indexType := range []string{"flat", "ivf_flat"} {
		t.Run(indexType, func(t *testing.T) {
			svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
			require.NoError(t, err)
			createIndexedNamespace(t, svc, "ns", indexType, map[string]string{"num_centroids": "2"},
				[]float32{0, 0}, []float32{10, 10}, []float32{9, 9})

			resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{
				Namespace: "ns", QueryVector: []float32{10, 10}, K: 1, ShardID: 1,
			})
			require.NoError(t, err)
			require.Len(t, resp.Results, 1)
			assert.Equal(t, uint64(2), resp.Results[0].ID)

			stats, err := svc.GetIndexStats(context.Background(), &GetIndexStatsRequest{Namespace: "ns", ShardID: 1})
			require.NoError(t, err)
			want, _ := parseIndexType(indexType)
			assert.Equal(t, want, stats.IndexType)
			assert.Equal(t, uint64(3), stats.VectorCount)
		})
	}
}

func TestVecBatchUpsert_IVFRefusesWrongDimensionBeforeWriting(t *testing.T) {
	ctx := context.Background()
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
	require.NoError(t, err)
	createIndexedNamespace(t, svc, "ns", "ivf_flat", map[string]string{"num_centroids": "2"}, []float32{0, 0})

	resp, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "ns", Vectors: []*VectorData{
		{ID: 2, Vector: []float32{10, 10}},
		{ID: 3, Vector: []float32{1, 2, 3}},
	}})
	assert.Nil(t, resp)
	mismatch := requireErrorAs[*DimensionMismatchError](t, err)
	assert.Equal(t, 2, mismatch.Expected)
	assert.Equal(t, 3, mismatch.Actual)

	stats, err := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: "ns", ShardID: 1})
	require.NoError(t, err)
	assert.Equal(t, uint64(1), stats.VectorCount, "no vector of a refused batch is written")

	_, err = svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "ns", Vectors: []*VectorData{
		{ID: 2, Vector: []float32{10, 10}},
		{ID: 3, Vector: []float32{9, 9}},
	}})
	require.NoError(t, err)

	found, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{
		Namespace: "ns", QueryVector: []float32{10, 10}, K: 1, ShardID: 1,
	})
	require.NoError(t, err)
	require.Len(t, found.Results, 1)
	assert.Equal(t, uint64(2), found.Results[0].ID)
}

// applyingRaftNode is a RaftNode double that commits each proposal by
// applying it, one entry at a time and in proposal order, through the real
// vector consensus state machine over the storage the service reads, and
// answers with the state machine's Result -- as a Raft log does, so a
// concurrent proposal never sees another half applied.
type applyingRaftNode struct {
	mu    sync.Mutex
	fsm   sm.StateMachine
	index uint64
}

func newApplyingRaftNode(t *testing.T, storage vector.Storage) *applyingRaftNode {
	t.Helper()
	fsm := statemachine.NewVectorConsensusFSMWithStorage(VectorShardID, 1, storage, nil)
	t.Cleanup(func() { require.NoError(t, fsm.Close(context.Background())) })
	return &applyingRaftNode{fsm: fsm}
}

func (n *applyingRaftNode) SyncPropose(ctx context.Context, _ uint64, data []byte) (interface{}, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.index++
	results := make([]sm.Result, 1)
	if err := n.fsm.Update(ctx, []sm.Entry{{Index: n.index, Cmd: data}}, results); err != nil {
		return nil, err
	}
	return results[0], nil
}

// vectorCountServices returns, per write path, a service over a fresh
// storage with namespace "conc" created for tenant-c: "local" writes the
// storage itself, "raft" commits every write through applyingRaftNode.
func vectorCountServices(t *testing.T) map[string]func(t *testing.T) (VectorService, *mockVectorStorage) {
	t.Helper()
	build := func(withRaft bool) func(t *testing.T) (VectorService, *mockVectorStorage) {
		return func(t *testing.T) (VectorService, *mockVectorStorage) {
			t.Helper()
			storage := newMockVectorStorage()
			var opts []VectorServiceOption
			if withRaft {
				opts = append(opts, WithRaftNode(newApplyingRaftNode(t, storage)))
			}
			svc, err := NewVectorService(storage, newMockLogger(), opts...)
			require.NoError(t, err)
			attachPrefixHomes(t, svc)
			_, err = svc.CreateNamespace(concurrencyCtx(), &CreateNamespaceRequest{Namespace: "conc", Dimension: 2})
			require.NoError(t, err)
			return svc, storage
		}
	}
	return map[string]func(t *testing.T) (VectorService, *mockVectorStorage){
		"local": build(false),
		"raft":  build(true),
	}
}

func concurrencyCtx() context.Context {
	return tenant.WithTenantID(context.Background(), "tenant-c")
}

// storedVectors is the number of vectors storage holds in namespace "conc".
func storedVectors(t *testing.T, storage *mockVectorStorage) float64 {
	t.Helper()
	storage.mu.RLock()
	defer storage.mu.RUnlock()
	return float64(len(storage.vectors[scopedFromContext(concurrencyCtx(), "conc")]))
}

// runTogether starts n calls of fn at once, released together by one
// channel close, and waits for all of them; no call sleeps.
func runTogether(t *testing.T, n int, fn func(i int) error) {
	t.Helper()
	start := make(chan struct{})
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs <- fn(i)
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

const concurrentWriters = 64

// TestVectorCountMetric_ConcurrentUpsertsOfOneNewIDCountItOnce pins the
// gauge to storage when many writers upsert the same new id at once: the
// id is stored once, so the gauge rises by one, not by one per writer that
// read it absent before any of them wrote.
func TestVectorCountMetric_ConcurrentUpsertsOfOneNewIDCountItOnce(t *testing.T) {
	for name, newService := range vectorCountServices(t) {
		t.Run(name, func(t *testing.T) {
			reg := isolatedRegistry(t)
			svc, storage := newService(t)

			runTogether(t, concurrentWriters, func(i int) error {
				_, err := svc.UpsertVector(concurrencyCtx(), &UpsertVectorRequest{Namespace: "conc", ID: 7, Vector: []float32{1, float32(i)}})
				return err
			})

			require.Equal(t, float64(1), storedVectors(t, storage))
			assert.Equal(t, storedVectors(t, storage), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-c"))
		})
	}
}

// TestVectorCountMetric_ConcurrentDeletesOfOneStoredIDRemoveItOnce pins
// the gauge to storage when many writers delete the same stored id at
// once: one vector goes, so the gauge falls by one, not by one per writer
// that read it present.
func TestVectorCountMetric_ConcurrentDeletesOfOneStoredIDRemoveItOnce(t *testing.T) {
	for name, newService := range vectorCountServices(t) {
		t.Run(name, func(t *testing.T) {
			reg := isolatedRegistry(t)
			svc, storage := newService(t)
			for _, id := range []uint64{1, 2} {
				_, err := svc.UpsertVector(concurrencyCtx(), &UpsertVectorRequest{Namespace: "conc", ID: id, Vector: []float32{1, 1}})
				require.NoError(t, err)
			}

			runTogether(t, concurrentWriters, func(int) error {
				// A delete that loses the race finds the id gone; the
				// storage may refuse it, which is not what is under test.
				_, _ = svc.DeleteVector(concurrencyCtx(), &DeleteVectorRequest{Namespace: "conc", ID: 1})
				return nil
			})

			require.Equal(t, float64(1), storedVectors(t, storage))
			assert.Equal(t, storedVectors(t, storage), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-c"))
		})
	}
}

// TestVectorCountMetric_ConcurrentOverlappingBatchesCountEachIDOnce pins
// the gauge to storage when batches sharing ids are upserted at once: each
// distinct id counts once however many batches carry it.
func TestVectorCountMetric_ConcurrentOverlappingBatchesCountEachIDOnce(t *testing.T) {
	for name, newService := range vectorCountServices(t) {
		t.Run(name, func(t *testing.T) {
			reg := isolatedRegistry(t)
			svc, storage := newService(t)

			// Batch i carries ids i%8 and (i+1)%8, so every id is in
			// several batches and eight distinct ids are stored in all.
			runTogether(t, concurrentWriters, func(i int) error {
				a, b := uint64(i%8), uint64((i+1)%8)
				_, err := svc.BatchUpsert(concurrencyCtx(), &BatchUpsertRequest{Namespace: "conc", Vectors: []*VectorData{
					{ID: a, Vector: []float32{1, float32(i)}},
					{ID: b, Vector: []float32{2, float32(i)}},
				}})
				if err != nil {
					return fmt.Errorf("batch %d: %w", i, err)
				}
				return nil
			})

			require.Equal(t, float64(8), storedVectors(t, storage))
			assert.Equal(t, storedVectors(t, storage), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-c"))
		})
	}
}

// TestVectorCountMetric_LocalSingleIDWritesCountOnceUnderAWideRace widens the
// window between a local write's stored read and its storage write: the read
// yields the processor several times before it returns. Without the
// per-namespace write lock, writers of one id would all read it as absent (or
// present) and each move the gauge; with it, each id moves the gauge once.
func TestVectorCountMetric_LocalSingleIDWritesCountOnceUnderAWideRace(t *testing.T) {
	reg := isolatedRegistry(t)
	storage := newMockVectorStorage()
	storage.getVectorFn = func(_ context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
		storage.mu.RLock()
		_, nsExists := storage.namespaces[namespace]
		vec, exists := storage.vectors[namespace][id]
		storage.mu.RUnlock()
		for i := 0; i < 8; i++ {
			runtime.Gosched()
		}
		if !nsExists {
			return nil, vector.ErrNamespaceNotFound
		}
		if !exists {
			return nil, vector.ErrVectorNotFound
		}
		return vec, nil
	}
	svc, err := NewVectorService(storage, newMockLogger())
	require.NoError(t, err)
	attachPrefixHomes(t, svc)
	_, err = svc.CreateNamespace(concurrencyCtx(), &CreateNamespaceRequest{Namespace: "conc", Dimension: 2})
	require.NoError(t, err)

	const rounds = 20
	for i := 0; i < rounds; i++ {
		id := uint64(1000 + i)
		runTogether(t, concurrentWriters, func(int) error {
			_, err := svc.UpsertVector(concurrencyCtx(), &UpsertVectorRequest{Namespace: "conc", ID: id, Vector: []float32{1, 1}})
			return err
		})
		require.Equal(t, float64(i+1), storedVectors(t, storage))
		require.Equal(t, storedVectors(t, storage), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-c"), "upsert round %d", i)
	}
	for i := 0; i < rounds; i++ {
		id := uint64(1000 + i)
		runTogether(t, concurrentWriters, func(int) error {
			// A delete that loses the race finds the id gone; the
			// storage may refuse it, which is not what is under test.
			_, _ = svc.DeleteVector(concurrencyCtx(), &DeleteVectorRequest{Namespace: "conc", ID: id})
			return nil
		})
		require.Equal(t, float64(rounds-i-1), storedVectors(t, storage))
		require.Equal(t, storedVectors(t, storage), tenantGauge(t, reg, "qrdb_vector_vector_count", "tenant-c"), "delete round %d", i)
	}
}

// TestVectorCountMetric_TenantTotalOnly verifies that the
// qrdb_vector_vector_count gauge carries the tenant alone, never a namespace
// name, and holds the tenant's total as namespaces gain vectors and are
// created and deleted beside each other.
func TestVectorCountMetric_TenantTotalOnly(t *testing.T) {
	reg := isolatedRegistry(t)
	svc, err := NewVectorService(newMockVectorStorage(), newMockLogger())
	require.NoError(t, err)
	svc.(*vectorService).SetTenantHomeResolver(prefixOnlyHomes{})

	ctx := tenant.WithTenantID(context.Background(), "tenant-x")
	other := tenant.WithTenantID(context.Background(), "tenant-y")
	create := func(ctx context.Context, ns string) {
		t.Helper()
		_, cerr := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: ns, Dimension: 2})
		require.NoError(t, cerr)
	}
	upsert := func(ctx context.Context, ns string, id uint64) {
		t.Helper()
		_, uerr := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: ns, ID: id, Vector: []float32{1, 2}})
		require.NoError(t, uerr)
	}
	counts := func() map[string]float64 {
		t.Helper()
		mf := gatherGaugeVec(t, reg, "qrdb_vector_vector_count")
		require.NotNil(t, mf)
		got := map[string]float64{}
		for _, m := range mf.GetMetric() {
			require.Len(t, m.GetLabel(), 1, "the tenant is the only label")
			got[labelValue(m, "tenant")] = m.GetGauge().GetValue()
		}
		return got
	}

	create(ctx, "payroll")
	upsert(ctx, "payroll", 1)
	upsert(ctx, "payroll", 2)
	create(ctx, "claims")
	assert.Equal(t, map[string]float64{"tenant-x": 2}, counts(), "a new empty namespace leaves the total")
	upsert(ctx, "claims", 1)
	create(other, "payroll")
	upsert(other, "payroll", 1)
	assert.Equal(t, map[string]float64{"tenant-x": 3, "tenant-y": 1}, counts())

	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "payroll", ID: 1})
	require.NoError(t, err)
	assert.Equal(t, map[string]float64{"tenant-x": 2, "tenant-y": 1}, counts())

	_, err = svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "payroll"})
	require.NoError(t, err)
	assert.Equal(t, map[string]float64{"tenant-x": 1, "tenant-y": 1}, counts(),
		"a deleted namespace takes only its own vectors")
}
