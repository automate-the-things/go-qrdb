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

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

func TestValidateCreateNamespaceRequest_NilRequest(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.CreateNamespace(ctx, nil)
	if err == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateCreateNamespaceRequest_ValidInput(t *testing.T) {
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

	// Valid request with all fields set.
	_, _ = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace:      "valid-ns",
		Dimension:      128,
		DistanceMetric: "L2",
		IndexType:      "FLAT",
	})
}

func TestValidateCreateNamespaceRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, createErr := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "", // empty namespace triggers validation error
		Dimension: 128,
	})
	if createErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateDeleteNamespaceRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, deleteErr := svc.DeleteNamespace(ctx, nil)
	if deleteErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateGetNamespaceInfoRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, getErr := svc.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: ""})
	if getErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateUpsertVectorRequest_NilRequest(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, upsertErr := svc.UpsertVector(ctx, nil)
	if upsertErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateUpsertVectorRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, upsertErr := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "",
		Vector:    []float32{1.0, 2.0, 3.0},
	})
	if upsertErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateUpsertVectorRequest_EmptyVector(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, upsertErr := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "ns",
		Vector:    nil, // empty vector
	})
	if upsertErr == nil {
		t.Fatal("expected error for empty vector, got nil")
	}
}

func TestValidateGetVectorRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, getErr := svc.GetVector(ctx, nil)
	if getErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateGetVectorRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, getErr := svc.GetVector(ctx, &GetVectorRequest{Namespace: "", ID: 1})
	if getErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateDeleteVectorRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, delErr := svc.DeleteVector(ctx, nil)
	if delErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateDeleteVectorRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, delErr := svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "", ID: 1})
	if delErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateBatchUpsertRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, batchErr := svc.BatchUpsert(ctx, nil)
	if batchErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateBatchUpsertRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, batchErr := svc.BatchUpsert(ctx, &BatchUpsertRequest{
		Namespace: "",
		Vectors:   []*VectorData{{Vector: []float32{1.0}}},
	})
	if batchErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateRebuildIndexRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, rebuildErr := svc.RebuildIndex(ctx, nil)
	if rebuildErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateRebuildIndexRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, rebuildErr := svc.RebuildIndex(ctx, &RebuildIndexRequest{Namespace: ""})
	if rebuildErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateGetRebuildProgressRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, progErr := svc.GetRebuildProgress(ctx, nil)
	if progErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateGetRebuildProgressRequest_EmptyJobID(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, progErr := svc.GetRebuildProgress(ctx, &GetRebuildProgressRequest{JobID: ""})
	if progErr == nil {
		t.Fatal("expected error for empty job_id (and empty namespace), got nil")
	}
}

func TestValidateGetIndexStatsRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, statsErr := svc.GetIndexStats(ctx, nil)
	if statsErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateGetIndexStatsRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, statsErr := svc.GetIndexStats(ctx, &GetIndexStatsRequest{Namespace: ""})
	if statsErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateCompactNamespaceRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, compactErr := svc.CompactNamespace(ctx, nil)
	if compactErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateCompactNamespaceRequest_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, compactErr := svc.CompactNamespace(ctx, &CompactNamespaceRequest{Namespace: ""})
	if compactErr == nil {
		t.Fatal("expected error for empty namespace, got nil")
	}
}

func TestValidateGetCompactionProgressRequest_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, progressErr := svc.GetCompactionProgress(ctx, nil)
	if progressErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateGetCompactionProgressRequest_EmptyBoth(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, progressErr := svc.GetCompactionProgress(ctx, &GetCompactionProgressRequest{
		OperationID: "",
		Namespace:   "",
	})
	if progressErr == nil {
		t.Fatal("expected error for empty operation_id and namespace, got nil")
	}
}

// BatchDeleteVectors nil/empty request.
func TestBatchDeleteVectors_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, delErr := svc.BatchDeleteVectors(ctx, nil)
	if delErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

// ListVectors nil/empty request.
func TestListVectors_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, listErr := svc.ListVectors(ctx, nil)
	if listErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

// UpdateMetadata nil/empty request.
func TestUpdateMetadata_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, updateErr := svc.UpdateMetadata(ctx, nil)
	if updateErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

// SearchByID nil/empty request.
func TestSearchByID_Nil(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	ctx := context.Background()
	_, searchErr := svc.SearchByID(ctx, nil)
	if searchErr == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestSearchByMetadata_Nil(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()
	_, err := svc.SearchByMetadata(ctx, nil)
	if err == nil {
		t.Fatal("expected error for nil request, got nil")
	}
}

func TestValidateCreateNamespaceRequest_ZeroDimension(t *testing.T) {
	svc := newVecSvc(t)
	ctx := context.Background()

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "valid-name",
		Dimension: 0, // zero dimension should fail
	})
	if err == nil {
		t.Fatal("expected error for zero dimension, got nil")
	}
}
