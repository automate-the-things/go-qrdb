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
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// =============================================================================
// Mock Vector Storage for Unit Testing
// =============================================================================

// vecMockStorage implements vector.Storage for testing vector service.
type vecMockStorage struct {
	upsertVectorFn       func(ctx context.Context, namespace string, vec *vector.VectorValue) error
	getVectorFn          func(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error)
	deleteVectorFn       func(ctx context.Context, namespace string, id uint64) error
	batchUpsertVectorsFn func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error
	batchDeleteVectorsFn func(ctx context.Context, namespace string, ids []uint64) error
	scanByMetadataFn     func(ctx context.Context, namespace, field, value string, opts *vector.ScanOptions) ([]*vector.VectorValue, error)
	scanByMultiFiltersFn func(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error)
	scanNamespaceFn      func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error)
	createNamespaceFn    func(ctx context.Context, info *vector.NamespaceInfo) error
	deleteNamespaceFn    func(ctx context.Context, namespace string) error
	listNamespacesFn     func(ctx context.Context) ([]vector.NamespaceInfo, error)
	getNamespaceInfoFn   func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error)
	getStatsFn           func(ctx context.Context, namespace string) (*vector.NamespaceStats, error)
	nextIDFn             func(namespace string) (uint64, error)
	batchAllocateIDsFn   func(namespace string, count int) ([]uint64, error)
	compactFn            func(ctx context.Context, namespace string) error
	cleanupTombstonesFn  func(ctx context.Context, olderThan time.Duration) error
	closeFn              func() error
	updateNamespaceFn    func(ctx context.Context, namespace string, update *vector.NamespaceUpdate) error
}

func newVecMockStorage() *vecMockStorage {
	return &vecMockStorage{}
}

// newBasicVecSvc builds a vector service over a fresh vecMockStorage. It
// carries no build constraint so that every vector test can use it, whatever
// its own.
func newBasicVecSvc(t *testing.T) (VectorService, *vecMockStorage) {
	t.Helper()
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)
	attachPrefixHomes(t, svc)
	return svc, storage
}

func (m *vecMockStorage) UpsertVector(ctx context.Context, namespace string, vec *vector.VectorValue) error {
	if m.upsertVectorFn != nil {
		return m.upsertVectorFn(ctx, namespace, vec)
	}
	return nil
}

func (m *vecMockStorage) GetVector(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
	if m.getVectorFn != nil {
		return m.getVectorFn(ctx, namespace, id)
	}
	return nil, vector.ErrVectorNotFound
}

func (m *vecMockStorage) DeleteVector(ctx context.Context, namespace string, id uint64) error {
	if m.deleteVectorFn != nil {
		return m.deleteVectorFn(ctx, namespace, id)
	}
	return nil
}

func (m *vecMockStorage) BatchUpsertVectors(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
	if m.batchUpsertVectorsFn != nil {
		return m.batchUpsertVectorsFn(ctx, namespace, vecs)
	}
	return nil
}

func (m *vecMockStorage) BatchDeleteVectors(ctx context.Context, namespace string, ids []uint64) error {
	if m.batchDeleteVectorsFn != nil {
		return m.batchDeleteVectorsFn(ctx, namespace, ids)
	}
	return nil
}

func (m *vecMockStorage) ScanByMetadata(ctx context.Context, namespace, field, value string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	if m.scanByMetadataFn != nil {
		return m.scanByMetadataFn(ctx, namespace, field, value, opts)
	}
	return nil, nil
}

func (m *vecMockStorage) ScanByMultipleFilters(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	if m.scanByMultiFiltersFn != nil {
		return m.scanByMultiFiltersFn(ctx, namespace, filters, opts)
	}
	return nil, nil
}

func (m *vecMockStorage) ScanNamespace(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	if m.scanNamespaceFn != nil {
		return m.scanNamespaceFn(ctx, namespace, opts)
	}
	return nil, nil
}

func (m *vecMockStorage) UpdateNamespace(ctx context.Context, namespace string, update *vector.NamespaceUpdate) (bool, error) {
	if m.updateNamespaceFn != nil {
		if err := m.updateNamespaceFn(ctx, namespace, update); err != nil {
			return false, err
		}
	}
	// Storage owns the merge and reports whether it changed an index
	// parameter, as every vector.VectorStorage does: apply the patch to the
	// record the mock serves.
	if m.getNamespaceInfoFn == nil {
		return false, nil
	}
	info, err := m.getNamespaceInfoFn(ctx, namespace)
	if err != nil || info == nil {
		return false, err
	}
	_, requiresRebuild := vector.ApplyNamespaceUpdate(info, update)
	return requiresRebuild, nil
}

func (m *vecMockStorage) CreateNamespace(ctx context.Context, info *vector.NamespaceInfo) error {
	if m.createNamespaceFn != nil {
		return m.createNamespaceFn(ctx, info)
	}
	return nil
}

func (m *vecMockStorage) DeleteNamespace(ctx context.Context, namespace string) error {
	if m.deleteNamespaceFn != nil {
		return m.deleteNamespaceFn(ctx, namespace)
	}
	return nil
}

func (m *vecMockStorage) ListNamespaces(ctx context.Context) ([]vector.NamespaceInfo, error) {
	if m.listNamespacesFn != nil {
		return m.listNamespacesFn(ctx)
	}
	return []vector.NamespaceInfo{}, nil
}

func (m *vecMockStorage) GetNamespaceInfo(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
	if m.getNamespaceInfoFn != nil {
		return m.getNamespaceInfoFn(ctx, namespace)
	}
	return nil, vector.ErrNamespaceNotFound
}

func (m *vecMockStorage) GetStats(ctx context.Context, namespace string) (*vector.NamespaceStats, error) {
	if m.getStatsFn != nil {
		return m.getStatsFn(ctx, namespace)
	}
	return &vector.NamespaceStats{}, nil
}

func (m *vecMockStorage) NextID(namespace string) (uint64, error) {
	if m.nextIDFn != nil {
		return m.nextIDFn(namespace)
	}
	return 1, nil
}

func (m *vecMockStorage) BatchAllocateIDs(namespace string, count int) ([]uint64, error) {
	if m.batchAllocateIDsFn != nil {
		return m.batchAllocateIDsFn(namespace, count)
	}
	ids := make([]uint64, count)
	for i := range ids {
		ids[i] = uint64(i + 1)
	}
	return ids, nil
}

func (m *vecMockStorage) Compact(ctx context.Context, namespace string) error {
	if m.compactFn != nil {
		return m.compactFn(ctx, namespace)
	}
	return nil
}

func (m *vecMockStorage) CleanupTombstones(ctx context.Context, olderThan time.Duration) error {
	if m.cleanupTombstonesFn != nil {
		return m.cleanupTombstonesFn(ctx, olderThan)
	}
	return nil
}

func (m *vecMockStorage) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

// =============================================================================
// Mock Vector Logger (unique name to avoid collision)
// =============================================================================

type vecTestLogger struct{}

func newVecTestLogger() *vecTestLogger                                              { return &vecTestLogger{} }
func (l *vecTestLogger) Debug(msg string, args ...any)                              {}
func (l *vecTestLogger) Debugf(format string, args ...interface{})                  {}
func (l *vecTestLogger) Info(msg string, args ...any)                               {}
func (l *vecTestLogger) Infof(format string, args ...interface{})                   {}
func (l *vecTestLogger) Warn(msg string, args ...any)                               {}
func (l *vecTestLogger) Warnf(format string, args ...interface{})                   {}
func (l *vecTestLogger) Error(msg string, args ...any)                              {}
func (l *vecTestLogger) Errorf(format string, args ...interface{})                  {}
func (l *vecTestLogger) Fatal(msg string)                                           {}
func (l *vecTestLogger) Fatalf(format string, args ...interface{})                  {}
func (l *vecTestLogger) WithField(key string, value interface{}) interfaces.Logger  { return l }
func (l *vecTestLogger) WithFields(fields map[string]interface{}) interfaces.Logger { return l }
func (l *vecTestLogger) WithError(err error) interfaces.Logger                      { return l }

// =============================================================================
// NewVectorService Construction Tests
// =============================================================================

func TestNewVectorService_LoadNamespacesError(t *testing.T) {
	storage := newVecMockStorage()
	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		return nil, errors.New("storage unavailable")
	}
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)

	require.Error(t, err)
	assert.Nil(t, svc)

	requireErrorAs[*VectorOperationError](t, err)
	assert.Contains(t, err.Error(), "load namespaces failed")
}

// =============================================================================
// Functional Options Tests
// =============================================================================

func TestWithRaftNode_Option(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	// reuse existing mockRaftNode from qrdb_test.go
	raftNode := &mockRaftNode{}

	svc, err := NewVectorService(storage, logger, WithRaftNode(raftNode))

	require.NoError(t, err)
	require.NotNil(t, svc)
}

func TestWithVectorShardID_Option(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger, WithVectorShardID(42))

	require.NoError(t, err)
	require.NotNil(t, svc)
}

func TestWithNodeID_Option(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger, WithNodeID("node-123"))

	require.NoError(t, err)
	require.NotNil(t, svc)
}

func TestNewVectorService_AllOptions(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()
	raftNode := &mockRaftNode{}

	svc, err := NewVectorService(
		storage,
		logger,
		WithRaftNode(raftNode),
		WithVectorShardID(3),
		WithNodeID("node-456"),
	)

	require.NoError(t, err)
	require.NotNil(t, svc)
}

// =============================================================================
// Namespace Operation Tests - Unique Tests Only
// =============================================================================

func TestVectorService_CreateNamespace_WithIndexType(t *testing.T) {
	storage := newVecMockStorage()
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return nil, vector.ErrNamespaceNotFound
	}
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &CreateNamespaceRequest{
		Namespace: "test-ns",
		Dimension: 128,
		IndexType: "FLAT",
	}

	// With FLAT index type, may succeed or fall through to HNSW creation
	// The test validates the code path reaches past validation
	resp, err := svc.CreateNamespace(context.Background(), req)
	if err != nil {
		// Expected: HNSW stub fails without vector build tag
		requireErrorAs[*VectorOperationError](t, err)
	} else {
		require.NotNil(t, resp)
		assert.Equal(t, "test-ns", resp.Namespace)
	}
}

func TestVectorService_CreateNamespace_EmptyName(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &CreateNamespaceRequest{
		Namespace: "",
		Dimension: 128,
	}

	resp, err := svc.CreateNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*InvalidVectorError](t, err)
}

func TestVectorService_CreateNamespace_AlreadyExists(t *testing.T) {
	storage := newVecMockStorage()
	storage.getNamespaceInfoFn = func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
		return &vector.NamespaceInfo{
			Name:      namespace,
			Dimension: 128,
		}, nil
	}
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &CreateNamespaceRequest{
		Namespace: "existing-ns",
		Dimension: 128,
	}

	resp, err := svc.CreateNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)

	requireErrorAs[*NamespaceExistsError](t, err)
}

func TestVectorService_DeleteNamespace_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &DeleteNamespaceRequest{
		Namespace: "",
	}

	resp, err := svc.DeleteNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_ListNamespaces_EmptyRequest(t *testing.T) {
	storage := newVecMockStorage()
	calls := 0
	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		calls++
		return []vector.NamespaceInfo{}, nil
	}
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{})

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Empty(t, resp.Namespaces)
}

func TestVectorService_ListNamespaces_StorageError(t *testing.T) {
	storage := newVecMockStorage()
	calls := 0
	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		calls++
		if calls == 1 {
			return []vector.NamespaceInfo{}, nil
		}
		return nil, errors.New("storage unavailable")
	}
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{})

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_GetNamespaceInfo_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.GetNamespaceInfo(context.Background(), &GetNamespaceInfoRequest{
		Namespace: "",
	})

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_UpsertVector_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &UpsertVectorRequest{
		Namespace: "",
		Vector:    []float32{0.1, 0.2, 0.3},
	}

	resp, err := svc.UpsertVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// GetVector Tests - Unique Tests Only
// =============================================================================

func TestVectorService_GetVector_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetVectorRequest{
		Namespace: "",
		ID:        1,
	}

	resp, err := svc.GetVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// DeleteVector Tests - Unique Tests Only
// =============================================================================

func TestVectorService_DeleteVector_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &DeleteVectorRequest{
		Namespace: "",
		ID:        1,
	}

	resp, err := svc.DeleteVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// Search Validation Tests - Unique Tests Only
// =============================================================================

func TestVectorService_SearchSimilar_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "",
		QueryVector: []float32{0.1, 0.2},
		K:           10,
	}

	resp, err := svc.SearchSimilar(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_SearchSimilar_EmptyVector(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "test-ns",
		QueryVector: []float32{},
		K:           10,
	}

	resp, err := svc.SearchSimilar(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_SearchSimilar_ZeroTopK(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "test-ns",
		QueryVector: []float32{0.1, 0.2},
		K:           0,
	}

	resp, err := svc.SearchSimilar(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// Batch Operation Validation Tests - Unique Tests Only
// =============================================================================

func TestVectorService_BatchUpsert_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &BatchUpsertRequest{
		Namespace: "",
		Vectors: []*VectorData{
			{Vector: []float32{0.1, 0.2}},
		},
	}

	resp, err := svc.BatchUpsert(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_SearchByMetadata_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchByMetadataRequest{
		Namespace: "",
		Filters:   map[string]interface{}{"key": "value"},
	}

	resp, err := svc.SearchByMetadata(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_SearchByMetadata_NoFilters(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchByMetadataRequest{
		Namespace: "test-ns",
		Filters:   map[string]interface{}{},
	}

	resp, err := svc.SearchByMetadata(context.Background(), req)

	// Empty filters returns empty results, not an error
	require.NoError(t, err)
	require.NotNil(t, resp)
}

// =============================================================================
// Index and Compaction Validation Tests - Unique Tests Only
// =============================================================================

func TestVectorService_RebuildIndex_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &RebuildIndexRequest{
		Namespace: "",
	}

	resp, err := svc.RebuildIndex(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_GetRebuildProgress_EmptyJobID(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetRebuildProgressRequest{
		JobID: "",
	}

	resp, err := svc.GetRebuildProgress(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_GetIndexStats_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetIndexStatsRequest{
		Namespace: "",
	}

	resp, err := svc.GetIndexStats(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_BatchDeleteVectors_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &BatchDeleteVectorsRequest{
		Namespace: "",
		IDs:       []uint64{1, 2},
	}

	resp, err := svc.BatchDeleteVectors(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_BatchDeleteVectors_EmptyIDs(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &BatchDeleteVectorsRequest{
		Namespace: "test-ns",
		IDs:       []uint64{},
	}

	resp, err := svc.BatchDeleteVectors(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_ListVectors_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &ListVectorsRequest{
		Namespace: "",
	}

	resp, err := svc.ListVectors(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_UpdateMetadata_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &UpdateVectorMetadataRequest{
		Namespace: "",
		ID:        1,
		Metadata:  map[string]interface{}{"key": "value"},
	}

	resp, err := svc.UpdateMetadata(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_SearchByID_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchByIDRequest{
		Namespace: "",
		ID:        1,
		K:         10,
	}

	resp, err := svc.SearchByID(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_HybridSearch_EmptyRequest(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &HybridSearchRequest{
		Namespace:   "test-ns",
		QueryVector: []float32{0.1, 0.2},
		K:           0,
	}

	resp, err := svc.HybridSearch(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_HybridSearch_EmptyNamespace(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &HybridSearchRequest{
		Namespace:   "",
		QueryVector: []float32{0.1, 0.2},
		K:           10,
	}

	resp, err := svc.HybridSearch(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

func TestVectorService_GetCompactionProgress_EmptyOperationID(t *testing.T) {
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetCompactionProgressRequest{
		OperationID: "",
	}

	resp, err := svc.GetCompactionProgress(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// RebuildJobState and CompactionJobState Struct Tests
// =============================================================================

func TestRebuildJobState_Fields(t *testing.T) {
	now := time.Now()
	completed := now.Add(time.Minute)

	state := &RebuildJobState{
		JobID:            "rebuild-123",
		Namespace:        "test-ns",
		InProgress:       true,
		VectorsProcessed: 500,
		TotalVectors:     1000,
		StartedAt:        now,
		CompletedAt:      &completed,
		Error:            nil,
	}

	assert.Equal(t, "rebuild-123", state.JobID)
	assert.Equal(t, "test-ns", state.Namespace)
	assert.True(t, state.InProgress)
	assert.Equal(t, uint64(500), state.VectorsProcessed)
	assert.Equal(t, uint64(1000), state.TotalVectors)
}

func TestCompactionJobState_Fields(t *testing.T) {
	now := time.Now()

	state := &CompactionJobState{
		OperationID:    "compact-456",
		Namespace:      "test-ns",
		InProgress:     false,
		BytesCompacted: 1024,
		TotalBytes:     2048,
		StartedAt:      now,
		Error:          errors.New("compaction failed"),
	}

	assert.Equal(t, "compact-456", state.OperationID)
	assert.False(t, state.InProgress)
	assert.Equal(t, int64(1024), state.BytesCompacted)
	assert.Error(t, state.Error)
}

// prefixOnlyHomes places every tenant in the node-wide store, the placement
// of a node whose tenants are all prefix tenants.
type prefixOnlyHomes struct{}

func (prefixOnlyHomes) InHome(context.Context, string) (bool, error) { return false, nil }

func (prefixOnlyHomes) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return nil, errors.New("prefix tenants have no home store")
}

// attachPrefixHomes attaches prefixOnlyHomes to svc.
func attachPrefixHomes(t testing.TB, svc VectorService) {
	t.Helper()
	homed, ok := svc.(interface{ SetTenantHomeResolver(TenantHomeResolver) })
	require.True(t, ok, "vector service takes a tenant home resolver")
	homed.SetTenantHomeResolver(prefixOnlyHomes{})
}

// fakeVectorHomes keeps "acme" in a home store and every other tenant
// prefix-scoped; resolveErr, when set, is the error Resolve returns.
type fakeVectorHomes struct {
	mu         sync.Mutex
	homes      map[string]*kvstoretest.GuardedMemoryStore
	resolveErr error
}

func newFakeVectorHomes() *fakeVectorHomes {
	return &fakeVectorHomes{homes: map[string]*kvstoretest.GuardedMemoryStore{}}
}

func (f *fakeVectorHomes) InHome(_ context.Context, tenantID string) (bool, error) {
	return tenantID == "acme", nil
}

func (f *fakeVectorHomes) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resolveErr != nil {
		return nil, f.resolveErr
	}
	home, ok := f.homes[tenantID]
	if !ok {
		home = kvstoretest.NewGuardedMemoryStore()
		f.homes[tenantID] = home
	}
	return home, nil
}

func (f *fakeVectorHomes) home(tenantID string) *kvstoretest.GuardedMemoryStore {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.homes[tenantID]
}

func newHomedVectorService(t *testing.T, homes TenantHomeResolver) (VectorService, *vector.MemoryVectorStorage) {
	t.Helper()
	nodeWide := vector.NewMemoryVectorStorage()
	svc, err := NewVectorService(nodeWide, newVecTestLogger())
	require.NoError(t, err)
	if homes != nil {
		svc.(interface{ SetTenantHomeResolver(TenantHomeResolver) }).SetTenantHomeResolver(homes)
	}
	return svc, nodeWide
}

// exerciseVectorNamespace creates "docs", upserts, gets, searches and lists
// it as the tenant in ctx.
func vectorHomeKeys(t *testing.T, home kvstore.KVStore) []string {
	t.Helper()
	keys, err := home.List(context.Background(), tenantVectorHomePrefix)
	require.NoError(t, err)
	return keys
}

// requireVectorHomeRefusal asserts every read and write of tenant in ctx is
// refused with *TenantVectorHomeError, and returns the last refusal.
func requireVectorHomeRefusal(t *testing.T, ctx context.Context, svc VectorService) *TenantVectorHomeError {
	t.Helper()
	var last *TenantVectorHomeError
	check := func(op string, err error) {
		t.Helper()
		homeErr, ok := errors.AsType[*TenantVectorHomeError](err)
		require.True(t, ok, "%s: got %v, want *TenantVectorHomeError", op, err)
		last = homeErr
	}
	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	check("create", err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}})
	check("upsert", err)
	_, err = svc.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1})
	check("get", err)
	_, err = svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1})
	check("search", err)
	_, err = svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	check("list", err)
	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "docs", ID: 1})
	check("delete vector", err)
	_, err = svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	check("delete namespace", err)
	return last
}

func TestVectorService_IsolatedTenantFailsClosedWithoutHome(t *testing.T) {
	homes := newFakeVectorHomes()
	homes.resolveErr = tenant.ErrTenantSealed
	svc, nodeWide := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	refusal := requireVectorHomeRefusal(t, ctx, svc)
	require.Equal(t, "acme", refusal.TenantID)
	require.ErrorIs(t, refusal, tenant.ErrTenantSealed)

	nodeNS, err := nodeWide.ListNamespaces(context.Background())
	require.NoError(t, err)
	require.Empty(t, nodeNS, "a refused tenant never reaches the node-wide store")
	vecs, err := nodeWide.ScanNamespace(context.Background(), scopedNamespace("acme", "docs"), nil)
	require.NoError(t, err)
	require.Empty(t, vecs)
}

func TestVectorService_IsolatedTenantRefusedWithoutResolver(t *testing.T) {
	svc, nodeWide := newHomedVectorService(t, nil)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	refusal := requireVectorHomeRefusal(t, ctx, svc)
	require.Equal(t, "acme", refusal.TenantID)

	nodeNS, err := nodeWide.ListNamespaces(context.Background())
	require.NoError(t, err)
	require.Empty(t, nodeNS, "without a resolver no tenant reaches the node-wide store")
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

func TestParseIndexType_AcceptsEveryWireName(t *testing.T) {
	cases := map[string]string{
		"":         "HNSW",
		"HNSW":     "HNSW",
		"hnsw":     "HNSW",
		"FLAT":     "FLAT",
		"flat":     "FLAT",
		"IVF":      "IVF",
		"ivf_flat": "IVF",
		"IVF_FLAT": "IVF",
	}
	for name, want := range cases {
		got, err := parseIndexType(name)
		require.NoError(t, err, "index type %q", name)
		assert.Equal(t, want, got, "index type %q", name)
	}
}

func TestParseIndexType_RefusesUnknownType(t *testing.T) {
	for _, name := range []string{"LSH", "ivf-flat", " FLAT", "PQ"} {
		_, err := parseIndexType(name)
		typeErr := requireErrorAs[*UnknownIndexTypeError](t, err)
		assert.Equal(t, name, typeErr.IndexType)
	}
}

func TestReportedIndexType_CanonicalWhenKnown(t *testing.T) {
	assert.Equal(t, "HNSW", reportedIndexType(""))
	assert.Equal(t, "IVF", reportedIndexType("ivf_flat"))
	assert.Equal(t, "FLAT", reportedIndexType("flat"))
}

func TestReportedIndexType_StoredValueWhenUnknown(t *testing.T) {
	assert.Equal(t, "LSH", reportedIndexType("LSH"))
}

func TestReportedDistanceMetric_StoredName(t *testing.T) {
	for _, name := range []string{"COSINE", "dot_product", "MANHATTAN"} {
		assert.Equal(t, name, reportedDistanceMetric(name))
	}
}

func TestReportedDistanceMetric_L2WhenUnrecorded(t *testing.T) {
	assert.Equal(t, "L2", reportedDistanceMetric(""))
}

func TestGetIndexStats_ReportsTheNamespaceMetric(t *testing.T) {
	for _, tt := range []struct{ stored, indexType, want string }{
		{"DOT_PRODUCT", "FLAT", "DOT_PRODUCT"},
		{"cosine", "IVF", "cosine"},
		{"", "IVF", "L2"},
	} {
		svc, storage := newBasicVecSvc(t)
		storage.getNamespaceInfoFn = func(_ context.Context, ns string) (*vector.NamespaceInfo, error) {
			return &vector.NamespaceInfo{Name: ns, Dimension: 2, DistanceMetric: tt.stored, IndexType: tt.indexType}, nil
		}
		stats, err := svc.GetIndexStats(context.Background(), &GetIndexStatsRequest{Namespace: "ns"})
		require.NoError(t, err)
		assert.Equal(t, tt.want, stats.DistanceMetric, "stored %q", tt.stored)
		assert.Equal(t, tt.indexType, stats.IndexType, "stored %q", tt.stored)
	}
}

func TestParseNamespaceGeometry_ResolvesMetricAndType(t *testing.T) {
	metric, indexType, err := parseNamespaceGeometry("cosine", "ivf_flat")
	require.NoError(t, err)
	assert.Equal(t, hnsw.CosineDistance, metric)
	assert.Equal(t, "IVF", indexType)

	metric, indexType, err = parseNamespaceGeometry("MANHATTAN", "")
	require.NoError(t, err, "HNSW implements Manhattan")
	assert.Equal(t, hnsw.ManhattanDistance, metric)
	assert.Equal(t, "HNSW", indexType)
}

func TestParseNamespaceGeometry_RefusesUnknownNames(t *testing.T) {
	_, _, err := parseNamespaceGeometry("HAMMING", "FLAT")
	requireErrorAs[*UnknownDistanceMetricError](t, err)
	_, _, err = parseNamespaceGeometry("L2", "LSH")
	requireErrorAs[*UnknownIndexTypeError](t, err)
}

func TestParseNamespaceGeometry_ManhattanOnEveryIndexType(t *testing.T) {
	for _, indexType := range []string{"HNSW", "FLAT", "IVF", "IVF_FLAT"} {
		metric, _, err := parseNamespaceGeometry("manhattan", indexType)
		require.NoError(t, err, indexType)
		assert.Equal(t, hnsw.ManhattanDistance, metric, indexType)
	}
}

func TestVectorIndexErrors_NameTheirSubject(t *testing.T) {
	assert.Contains(t, (&UnknownIndexTypeError{IndexType: "LSH"}).Error(), `"LSH"`)
	assert.Contains(t, (&VectorIndexUntrainedError{Namespace: "docs"}).Error(), `"docs"`)
}

func TestNewLiveNamespaceIndex_CarriesNamespaceAndDimension(t *testing.T) {
	idx, err := newLiveNamespaceIndex(&vector.NamespaceInfo{Name: "ns", Dimension: 3}, liveIndexTypes["IVF"], hnsw.CosineDistance, nil)
	require.NoError(t, err)
	adapter := idx.(*liveIndexAdapter)
	assert.Equal(t, "ns", adapter.namespace)
	assert.Equal(t, uint32(3), adapter.dimension)
	assert.Equal(t, 3, idx.GetStats().Dimensions)
}

func TestValidateCreateNamespaceRequest_IndexType(t *testing.T) {
	vs := &vectorService{}
	require.NoError(t, vs.validateCreateNamespaceRequest(&CreateNamespaceRequest{
		Namespace: "ns", Dimension: 4, IndexType: "ivf_flat",
	}))
	err := vs.validateCreateNamespaceRequest(&CreateNamespaceRequest{
		Namespace: "ns", Dimension: 4, IndexType: "LSH",
	})
	requireErrorAs[*UnknownIndexTypeError](t, err)
	err = vs.validateCreateNamespaceRequest(&CreateNamespaceRequest{
		Namespace: "ns", Dimension: 4, IndexType: "FLAT", DistanceMetric: "MANHATTAN",
	})
	require.NoError(t, err, "FLAT implements Manhattan")
}

// createIndexedNamespace creates a namespace of the given index type through
// the service and upserts vectors, ids from 1, in order.
func createIndexedNamespace(t *testing.T, svc VectorService, name, indexType string, config map[string]string, vectors ...[]float32) {
	t.Helper()
	ctx := context.Background()
	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: name, Dimension: 2, IndexType: indexType, IndexConfig: config, ShardID: 1,
	})
	require.NoError(t, err)
	for i, vec := range vectors {
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: name, ID: uint64(i + 1), Vector: vec, ShardID: 1})
		require.NoError(t, err)
	}
}

func TestVecSearchSimilar_UntrainedIVFRefused(t *testing.T) {
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
	require.NoError(t, err)
	createIndexedNamespace(t, svc, "ns", "IVF", nil, []float32{1, 1})

	resp, err := svc.SearchSimilar(context.Background(), &SearchSimilarRequest{
		Namespace: "ns", QueryVector: []float32{1, 1}, K: 1, ShardID: 1,
	})
	assert.Nil(t, resp)
	untrained := requireErrorAs[*VectorIndexUntrainedError](t, err)
	assert.Equal(t, "ns", untrained.Namespace)
}

func TestVecCreateNamespace_UnknownIndexTypeRefusedBeforeStorage(t *testing.T) {
	svc, storage := newBasicVecSvc(t)
	stored := false
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		stored = true
		return nil
	}

	resp, err := svc.CreateNamespace(context.Background(), &CreateNamespaceRequest{
		Namespace: "lsh-ns", Dimension: 4, IndexType: "LSH",
	})

	assert.Nil(t, resp)
	requireErrorAs[*UnknownIndexTypeError](t, err)
	assert.False(t, stored, "a refused namespace must not reach storage")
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

// closeGuard stands in for the storage owner's Close: once closed is set,
// any storage call the service makes is the #1171 defect, a background job
// touching storage its owner has closed.
type closeGuard struct {
	closed  atomic.Bool
	touched atomic.Bool
}

func (g *closeGuard) touch() {
	if g.closed.Load() {
		g.touched.Store(true)
	}
}

// TestVectorClose_WaitsForAsyncCompaction holds an async compaction inside
// storage.Compact until its context ends, closes the service, and asserts
// Close cancelled it and returned only after the job had finished.
func TestVectorClose_WaitsForAsyncCompaction(t *testing.T) {
	svc, storage := newCoverageVecSvc(t, "close-ns", 3, 4096)
	guard := &closeGuard{}
	entered := make(chan struct{})
	var returned atomic.Bool

	storage.getStatsFn = func(ctx context.Context, namespace string) (*vector.NamespaceStats, error) {
		guard.touch()
		return &vector.NamespaceStats{SizeBytes: 4096}, nil
	}
	storage.compactFn = func(ctx context.Context, namespace string) error {
		guard.touch()
		close(entered)
		<-ctx.Done()
		returned.Store(true)
		return ctx.Err()
	}

	resp, err := svc.CompactNamespace(context.Background(), &CompactNamespaceRequest{
		Namespace: "close-ns",
		Async:     true,
	})
	require.NoError(t, err)
	require.NotEmpty(t, resp.OperationID)
	<-entered

	require.NoError(t, svc.Close())
	assert.True(t, returned.Load(), "Close returned before the async compaction stopped")

	svc.jobMu.RLock()
	job := svc.compactionJobs[resp.OperationID]
	svc.jobMu.RUnlock()
	require.NotNil(t, job)
	job.mu.RLock()
	inProgress, jobErr := job.InProgress, job.Error
	job.mu.RUnlock()
	assert.False(t, inProgress)
	assert.ErrorIs(t, jobErr, context.Canceled)

	guard.closed.Store(true)
	require.NoError(t, storage.Close())
	assert.False(t, guard.touched.Load(), "a compaction touched storage after Close")
}

// TestVectorClose_RefusesAsyncJobsAfterClose asserts a compaction or a
// rebuild requested after Close is refused with the typed closed error,
// registers no job and never reaches storage.
func TestVectorClose_RefusesAsyncJobsAfterClose(t *testing.T) {
	svc, storage := newCoverageVecSvc(t, "after-close-ns", 3, 4096)
	var reached atomic.Bool
	storage.compactFn = func(ctx context.Context, namespace string) error {
		reached.Store(true)
		return nil
	}
	storage.scanNamespaceFn = func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
		reached.Store(true)
		return nil, nil
	}

	require.NoError(t, svc.Close())

	for _, async := range []bool{true, false} {
		_, err := svc.CompactNamespace(context.Background(), &CompactNamespaceRequest{
			Namespace: "after-close-ns",
			Async:     async,
		})
		requireErrorAs[*VectorServiceClosedError](t, err)

		_, err = svc.RebuildIndex(context.Background(), &RebuildIndexRequest{
			Namespace: "after-close-ns",
			Async:     async,
		})
		requireErrorAs[*VectorServiceClosedError](t, err)
	}

	assert.False(t, reached.Load())
	svc.jobMu.RLock()
	defer svc.jobMu.RUnlock()
	assert.Empty(t, svc.compactionJobs)
	assert.Empty(t, svc.rebuildJobs)
}

// TestVectorStartBackground_RefusesAfterClose covers the refusal inside
// startBackground itself, which a request reaching it after its own closed
// check -- Close landing between the two -- meets, and the job-map cleanup
// each async path does on that refusal.
func TestVectorStartBackground_RefusesAfterClose(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "", 3, 0)
	require.NoError(t, svc.Close())

	ran := false
	err := svc.startBackground(func(context.Context) { ran = true })
	requireErrorAs[*VectorServiceClosedError](t, err)
	assert.False(t, ran)
}

// TestVectorStartBackground_RunsOnBackgroundContext asserts a job started
// before Close runs on the service's context, live until Close cancels it.
func TestVectorStartBackground_RunsOnBackgroundContext(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "", 3, 0)
	got := make(chan context.Context, 1)
	require.NoError(t, svc.startBackground(func(ctx context.Context) { got <- ctx }))

	ctx := <-got
	require.NoError(t, svc.Close())
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
}

// TestVectorClose_Idempotent asserts a second Close is a no-op, and that the
// service is the io.Closer the lifecycle's assertion relies on.
func TestVectorClose_Idempotent(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "", 3, 0)
	var closer io.Closer = svc
	require.NoError(t, closer.Close())
	require.NoError(t, closer.Close())
}

// TestVectorPerformCompaction_CancelledBeforeStart asserts a compaction whose
// context Close has already cancelled records the cancellation and does not
// reach storage.
func TestVectorPerformCompaction_CancelledBeforeStart(t *testing.T) {
	svc, storage := newCoverageVecSvc(t, "cancel-ns", 3, 4096)
	var reached atomic.Bool
	storage.getStatsFn = func(ctx context.Context, namespace string) (*vector.NamespaceStats, error) {
		reached.Store(true)
		return nil, nil
	}
	storage.compactFn = func(ctx context.Context, namespace string) error {
		reached.Store(true)
		return nil
	}

	job := &CompactionJobState{OperationID: "op-cancel", InProgress: true}
	svc.compactionJobs["op-cancel"] = job

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := svc.performCompaction(ctx, "op-cancel", "cancel-ns")
	opErr := requireErrorAs[*VectorOperationError](t, err)
	assert.ErrorIs(t, opErr, context.Canceled)
	assert.False(t, reached.Load())
	assert.ErrorIs(t, job.Error, context.Canceled)
	assert.False(t, job.InProgress)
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

// TestVectorClose_ConcurrentCallersWaitForJobs holds a background job past
// cancellation and closes the service twice concurrently: the second Close,
// begun after the first has already set closed, must not return until the
// held job has stopped either.
func TestVectorClose_ConcurrentCallersWaitForJobs(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "close-ns", 3, 4096)
	cancelled := make(chan struct{})
	release := make(chan struct{})
	var finished atomic.Bool

	require.NoError(t, svc.startBackground(func(ctx context.Context) {
		<-ctx.Done()
		close(cancelled)
		<-release
		finished.Store(true)
	}))

	firstDone := make(chan error, 1)
	go func() { firstDone <- svc.Close() }()
	// The job observed cancellation, so the first Close has set closed.
	<-cancelled

	go close(release)
	require.NoError(t, svc.Close())
	assert.True(t, finished.Load(), "second Close returned before the held job stopped")

	require.NoError(t, <-firstDone)
	assert.True(t, finished.Load(), "first Close returned before the held job stopped")
}

// TestVectorClose_TwoClosersAfterJobsDrain closes an idle service from two
// goroutines; both return nil and the service stays closed.
func TestVectorClose_TwoClosersAfterJobsDrain(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "close-ns", 3, 4096)
	done := make(chan error, 2)
	go func() { done <- svc.Close() }()
	go func() { done <- svc.Close() }()
	require.NoError(t, <-done)
	require.NoError(t, <-done)

	err := svc.startBackground(func(context.Context) {})
	var closedErr *VectorServiceClosedError
	assert.ErrorAs(t, err, &closedErr)
}

// newTouchTrackingVecSvc returns a closed service over storage that is still
// open and records any access to it, so a test can tell an entry point that
// refused a request from one that reached storage after Close.
func newTouchTrackingVecSvc(t *testing.T) (*vectorService, *atomic.Bool) {
	t.Helper()
	svc, storage := newCoverageVecSvc(t, "close-ns", 3, 4096)
	var touched atomic.Bool
	vec := &vector.VectorValue{ID: 1, Embedding: []float32{1, 2, 3}}
	storage.getVectorFn = func(context.Context, string, uint64) (*vector.VectorValue, error) {
		touched.Store(true)
		return vec, nil
	}
	storage.batchDeleteVectorsFn = func(context.Context, string, []uint64) error {
		touched.Store(true)
		return nil
	}
	storage.deleteVectorFn = func(context.Context, string, uint64) error {
		touched.Store(true)
		return nil
	}
	storage.scanNamespaceFn = func(context.Context, string, *vector.ScanOptions) ([]*vector.VectorValue, error) {
		touched.Store(true)
		return []*vector.VectorValue{vec}, nil
	}
	info := storage.getNamespaceInfoFn
	storage.getNamespaceInfoFn = func(ctx context.Context, ns string) (*vector.NamespaceInfo, error) {
		touched.Store(true)
		return info(ctx, ns)
	}
	require.NoError(t, svc.Close())
	return svc, &touched
}

// TestVectorEntryPoints_RefuseAfterClose drives every entry point that used
// to reach storage before a guarded method after Close, with storage still
// open: each must refuse with VectorServiceClosedError and touch nothing.
func TestVectorEntryPoints_RefuseAfterClose(t *testing.T) {
	calls := map[string]func(*vectorService) error{
		"BatchDeleteVectors": func(svc *vectorService) error {
			_, err := svc.BatchDeleteVectors(context.Background(), &BatchDeleteVectorsRequest{
				Namespace: "close-ns", IDs: []uint64{1, 2},
			})
			return err
		},
		"ListVectors": func(svc *vectorService) error {
			_, err := svc.ListVectors(context.Background(), &ListVectorsRequest{Namespace: "close-ns"})
			return err
		},
		"UpdateMetadata": func(svc *vectorService) error {
			_, err := svc.UpdateMetadata(context.Background(), &UpdateVectorMetadataRequest{
				Namespace: "close-ns", ID: 1, Metadata: map[string]interface{}{"k": "v"},
			})
			return err
		},
		"SearchByID": func(svc *vectorService) error {
			_, err := svc.SearchByID(context.Background(), &SearchByIDRequest{
				Namespace: "close-ns", ID: 1, K: 1,
			})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			svc, touched := newTouchTrackingVecSvc(t)
			err := call(svc)
			var closedErr *VectorServiceClosedError
			require.ErrorAs(t, err, &closedErr)
			assert.False(t, touched.Load(), "%s reached storage after Close", name)
		})
	}
}

// TestVectorAdmit_RunsAccessWhileOpen checks admit's open path: the access
// runs and its error is returned unchanged.
func TestVectorAdmit_RunsAccessWhileOpen(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "close-ns", 3, 4096)
	ran := false
	require.NoError(t, svc.admit(func() error {
		ran = true
		return nil
	}))
	assert.True(t, ran)

	assert.ErrorIs(t, svc.admit(func() error { return vector.ErrVectorNotFound }), vector.ErrVectorNotFound)
}

// TestVectorAdmit_RefusesAfterClose checks admit's closed path: the access
// never runs.
func TestVectorAdmit_RefusesAfterClose(t *testing.T) {
	svc, _ := newCoverageVecSvc(t, "close-ns", 3, 4096)
	require.NoError(t, svc.Close())
	ran := false
	err := svc.admit(func() error {
		ran = true
		return nil
	})
	var closedErr *VectorServiceClosedError
	require.ErrorAs(t, err, &closedErr)
	assert.False(t, ran)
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

func TestVectorNotFoundError(t *testing.T) {
	err := &VectorNotFoundError{Namespace: "embeddings", ID: "vec-42"}
	expected := "service: vector not found: embeddings/vec-42"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestVectorNotFoundErrorEmptyFields(t *testing.T) {
	err := &VectorNotFoundError{}
	expected := "service: vector not found: /"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestNamespaceNotFoundError(t *testing.T) {
	err := &NamespaceNotFoundError{Namespace: "documents"}
	expected := "service: namespace not found: documents"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestNamespaceNotFoundErrorEmptyNamespace(t *testing.T) {
	err := &NamespaceNotFoundError{}
	expected := "service: namespace not found: "
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestNamespaceExistsError(t *testing.T) {
	err := &NamespaceExistsError{Namespace: "images"}
	expected := "service: namespace already exists: images"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestNamespaceExistsErrorEmptyNamespace(t *testing.T) {
	err := &NamespaceExistsError{}
	expected := "service: namespace already exists: "
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestDimensionMismatchError(t *testing.T) {
	err := &DimensionMismatchError{Expected: 384, Actual: 768}
	expected := "service: dimension mismatch: expected 384, got 768"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestDimensionMismatchErrorZeroDimensions(t *testing.T) {
	err := &DimensionMismatchError{Expected: 0, Actual: 0}
	expected := "service: dimension mismatch: expected 0, got 0"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestInvalidVectorError(t *testing.T) {
	err := &InvalidVectorError{Reason: "contains NaN values"}
	expected := "service: invalid vector: contains NaN values"
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestInvalidVectorErrorEmptyReason(t *testing.T) {
	err := &InvalidVectorError{}
	expected := "service: invalid vector: "
	if err.Error() != expected {
		t.Errorf("Error() = %q, want %q", err.Error(), expected)
	}
}

func TestInvalidNamespaceNameError(t *testing.T) {
	err := &InvalidNamespaceNameError{Name: "bad\x1fname", Reason: "contains illegal control character 0x1f"}
	got := err.Error()
	if got == "" {
		t.Error("Error() must return non-empty string")
	}
}

// ---------------------------------------------------------------------------
// validateNamespaceName tests
// ---------------------------------------------------------------------------

func TestValidateNamespaceName_ValidNames(t *testing.T) {
	valid := []string{
		"docs",
		"my-vectors",
		"namespace_with_underscore",
		"ns123",
		"a",
		"UPPERCASE",
		"with spaces", // spaces (0x20) are allowed
		"unicode-αβγ", // multi-byte UTF-8 is fine
	}
	for _, name := range valid {
		t.Run(name, func(t *testing.T) {
			if err := validateNamespaceName(name); err != nil {
				t.Errorf("validateNamespaceName(%q) = %v, want nil", name, err)
			}
		})
	}
}

func TestValidateNamespaceName_RejectsEmpty(t *testing.T) {
	err := validateNamespaceName("")
	if err == nil {
		t.Fatal("expected error for empty name, got nil")
	}
	var target *InvalidNamespaceNameError
	if !errors.As(err, &target) {
		t.Fatalf("expected InvalidNamespaceNameError, got %T: %v", err, err)
	}
}

func TestValidateNamespaceName_RejectsControlBytes(t *testing.T) {
	controls := []struct {
		name string
		b    byte
	}{
		{"null byte", 0x00},
		{"unit separator (namespaceSep)", 0x1f},
		{"tab", 0x09},
		{"newline", 0x0a},
		{"carriage return", 0x0d},
		{"escape", 0x1b},
	}
	for _, tc := range controls {
		t.Run(tc.name, func(t *testing.T) {
			name := "valid" + string([]byte{tc.b}) + "suffix"
			err := validateNamespaceName(name)
			if err == nil {
				t.Fatalf("validateNamespaceName(%q) = nil, want error for control byte 0x%02x", name, tc.b)
			}
			var target *InvalidNamespaceNameError
			if !errors.As(err, &target) {
				t.Fatalf("expected InvalidNamespaceNameError, got %T: %v", err, err)
			}
		})
	}
}

func TestValidateNamespaceName_RejectsTooLong(t *testing.T) {
	name := ""
	for i := 0; i <= maxNamespaceNameLen; i++ {
		name += "a"
	}
	err := validateNamespaceName(name)
	if err == nil {
		t.Fatal("validateNamespaceName: expected error for name exceeding max length, got nil")
	}
	var target *InvalidNamespaceNameError
	if !errors.As(err, &target) {
		t.Fatalf("expected InvalidNamespaceNameError, got %T: %v", err, err)
	}
}

func TestValidateNamespaceName_MaxLengthExactlyAccepted(t *testing.T) {
	name := ""
	for i := 0; i < maxNamespaceNameLen; i++ {
		name += "a"
	}
	if err := validateNamespaceName(name); err != nil {
		t.Errorf("validateNamespaceName: expected nil for exactly-max-length name, got %v", err)
	}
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

func TestVectorServiceClosedError(t *testing.T) {
	var err error = &VectorServiceClosedError{}
	assert.Equal(t, "service: vector service is closed", err.Error())
	requireErrorAs[*VectorServiceClosedError](t, fmt.Errorf("wrapped: %w", err))
}

func TestVectorJobNotFoundError(t *testing.T) {
	assert.Equal(t, "service: vector rebuild job not found: job-1",
		(&VectorJobNotFoundError{Job: "rebuild", ID: "job-1"}).Error())
	assert.Equal(t, "service: vector compaction job not found: ns",
		(&VectorJobNotFoundError{Job: "compaction", ID: "ns"}).Error())
}

func TestVectorOperationError(t *testing.T) {
	cause := errors.New("disk full")
	err := &VectorOperationError{Op: "upsert vector", Err: cause}
	assert.Equal(t, "service: vector upsert vector failed: disk full", err.Error())
	assert.ErrorIs(t, err, cause, "Unwrap must expose the cause")

	bare := &VectorOperationError{Op: "raft proposal"}
	assert.Equal(t, "service: vector raft proposal failed", bare.Error())
	assert.NoError(t, bare.Unwrap())
}

// TestVectorStorageError_TranslatesEverySentinel pins go-qrdb#331's
// translation: each storage sentinel becomes the typed error the transports
// classify, wrapped or not, and names the LOGICAL namespace.
func TestVectorStorageError_TranslatesEverySentinel(t *testing.T) {
	for _, tc := range []struct {
		sentinel error
		check    func(t *testing.T, err error)
	}{
		{vector.ErrNamespaceNotFound, func(t *testing.T, err error) {
			assert.Equal(t, "docs", requireErrorAs[*NamespaceNotFoundError](t, err).Namespace)
		}},
		{vector.ErrNamespaceExists, func(t *testing.T, err error) {
			assert.Equal(t, "docs", requireErrorAs[*NamespaceExistsError](t, err).Namespace)
		}},
		{vector.ErrVectorNotFound, func(t *testing.T, err error) {
			got := requireErrorAs[*VectorNotFoundError](t, err)
			assert.Equal(t, "docs", got.Namespace)
			assert.Equal(t, "42", got.ID)
		}},
		{vector.ErrStorageClosed, func(t *testing.T, err error) {
			requireErrorAs[*VectorServiceClosedError](t, err)
		}},
		{vector.ErrInvalidNamespace, func(t *testing.T, err error) { requireErrorAs[*InvalidVectorError](t, err) }},
		{vector.ErrInvalidID, func(t *testing.T, err error) { requireErrorAs[*InvalidVectorError](t, err) }},
		{vector.ErrInvalidVector, func(t *testing.T, err error) { requireErrorAs[*InvalidVectorError](t, err) }},
		{vector.ErrEmptyBatch, func(t *testing.T, err error) { requireErrorAs[*InvalidVectorError](t, err) }},
		{vector.ErrBatchTooLarge, func(t *testing.T, err error) { requireErrorAs[*InvalidVectorError](t, err) }},
	} {
		t.Run(tc.sentinel.Error(), func(t *testing.T) {
			tc.check(t, vectorStorageError("op", "docs", 42, tc.sentinel))
			tc.check(t, vectorStorageError("op", "docs", 42, fmt.Errorf("pebble: %w", tc.sentinel)))
		})
	}
	if len(vectorStorageErrors) != 9 {
		t.Errorf("vectorStorageErrors has %d rows; this test covers 9 — add the new sentinel here", len(vectorStorageErrors))
	}
}

// TestVectorStorageError_ClosedStoreWinsOverWhatItWraps: an error carrying
// both a closed store and an absence is reported as the closed store — the
// ordered table's point, which a map could not guarantee.
func TestVectorStorageError_ClosedStoreWinsOverWhatItWraps(t *testing.T) {
	both := errors.Join(vector.ErrNamespaceNotFound, vector.ErrStorageClosed)
	for i := 0; i < 20; i++ {
		requireErrorAs[*VectorServiceClosedError](t, vectorStorageError("op", "docs", 0, both))
	}
}

// TestVectorStorageError_UnknownIsAServerFault: anything the storage layer
// does not name is the server's, not the caller's.
func TestVectorStorageError_UnknownIsAServerFault(t *testing.T) {
	cause := errors.New("io error")
	got := requireErrorAs[*VectorOperationError](t, vectorStorageError("upsert vector", "docs", 1, cause))
	assert.Equal(t, "upsert vector", got.Op)
	assert.ErrorIs(t, got, cause)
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

// TestVecBatchUpsert_IVFRefusesWrongDimensionBeforeWriting drives the
// case where one wrong-length vector in a batch, once stored, would sit in
// the IVF index's pending set and keep every later training attempt from
// succeeding: the batch is refused whole, nothing is written, and the
// namespace keeps training and searching.
// infoFailingStorage is a vector.Storage whose namespace metadata cannot be
// read while every other operation, batch writes included, succeeds.
type infoFailingStorage struct {
	vector.Storage
	err error
}

func (s *infoFailingStorage) GetNamespaceInfo(context.Context, string) (*vector.NamespaceInfo, error) {
	return nil, s.err
}

// TestVecBatchUpsert_RefusesWhenNamespaceInfoUnreadable pins that a batch
// whose namespace dimension cannot be read is not written: without the
// dimension, a batch of the wrong length validates against itself.
func TestVecBatchUpsert_RefusesWhenNamespaceInfoUnreadable(t *testing.T) {
	ctx := context.Background()
	backing := vector.NewMemoryVectorStorage()
	setup, err := NewVectorService(backing, newVecTestLogger())
	require.NoError(t, err)
	createIndexedNamespace(t, setup, "ns", "flat", nil, []float32{0, 0})

	storage := &infoFailingStorage{Storage: backing, err: vector.ErrNamespaceNotFound}
	svc, err := NewVectorService(storage, newVecTestLogger())
	require.NoError(t, err)

	resp, err := svc.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "ns", Vectors: []*VectorData{
		{ID: 2, Vector: []float32{1, 2, 3}},
		{ID: 3, Vector: []float32{4, 5, 6}},
	}})
	assert.Nil(t, resp)
	notFound := requireErrorAs[*NamespaceNotFoundError](t, err)
	assert.Equal(t, "ns", notFound.Namespace)

	_, err = backing.GetVector(ctx, "ns", 2)
	assert.Error(t, err, "no vector of a refused batch is written")
}

// TestVecBatchUpsert_RefusesUnknownNamespace pins the same refusal through
// a real storage: a batch into a namespace that does not exist is an error.
func TestVecBatchUpsert_RefusesUnknownNamespace(t *testing.T) {
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
	require.NoError(t, err)

	resp, err := svc.BatchUpsert(context.Background(), &BatchUpsertRequest{Namespace: "missing", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{1, 2}},
	}})
	assert.Nil(t, resp)
	requireErrorAs[*NamespaceNotFoundError](t, err)
}

func TestValidateBatchDimensions_NamespaceDimension(t *testing.T) {
	require.NoError(t, validateBatchDimensions([]*VectorData{
		{ID: 1, Vector: []float32{1, 2}}, {ID: 2, Vector: []float32{3, 4}},
	}, 2))

	mismatch := requireErrorAs[*DimensionMismatchError](t, validateBatchDimensions([]*VectorData{
		{ID: 1, Vector: []float32{1, 2, 3}},
	}, 2))
	assert.Equal(t, 2, mismatch.Expected)
	assert.Equal(t, 3, mismatch.Actual)
}

func TestValidateBatchDimensions_BatchAgreesWithItself(t *testing.T) {
	require.NoError(t, validateBatchDimensions([]*VectorData{
		{ID: 1, Vector: []float32{1, 2, 3}}, {ID: 2, Vector: []float32{4, 5, 6}},
	}, 0))

	mismatch := requireErrorAs[*DimensionMismatchError](t, validateBatchDimensions([]*VectorData{
		{ID: 1, Vector: []float32{1, 2, 3}}, {ID: 2, Vector: []float32{4, 5}},
	}, 0))
	assert.Equal(t, 3, mismatch.Expected)
	assert.Equal(t, 2, mismatch.Actual)
}

func TestValidateBatchDimensions_RefusesNilEntry(t *testing.T) {
	requireErrorAs[*InvalidVectorError](t, validateBatchDimensions([]*VectorData{
		{ID: 1, Vector: []float32{1, 2}}, nil,
	}, 2))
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

// newCoverageVecSvc builds a vector service over a vecMockStorage that
// reports one system-tenant namespace, or none when namespace is empty.
// Untagged, because callers in the qrdb_vector build and in every build
// (vector_close_test.go) use it.
func newCoverageVecSvc(t *testing.T, namespace string, dimension uint32, storageBytes int64) (*vectorService, *vecMockStorage) {
	t.Helper()
	storage := newVecMockStorage()
	logger := newVecTestLogger()

	// The scoped name used for system-tenant requests (no ctx tenant set).
	scoped := scopedNamespace(tenantid.System, namespace)

	storage.listNamespacesFn = func(ctx context.Context) ([]vector.NamespaceInfo, error) {
		if namespace == "" {
			return []vector.NamespaceInfo{}, nil
		}
		return []vector.NamespaceInfo{
			{
				Name:           scoped,
				Dimension:      dimension,
				VectorCount:    0,
				DistanceMetric: "L2",
				IndexType:      "HNSW",
				StorageBytes:   storageBytes,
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
				VectorCount:    5,
				DistanceMetric: "L2",
				IndexType:      "HNSW",
				StorageBytes:   storageBytes,
				CreatedAt:      time.Now().UnixNano(),
				UpdatedAt:      time.Now().UnixNano(),
			}, nil
		}
		return nil, vector.ErrNamespaceNotFound
	}

	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Cast to concrete type for internal field access
	concrete := svc.(*vectorService)
	attachPrefixHomes(t, concrete)
	return concrete, storage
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

func TestVectorIndexWarmingError_ErrorAndRetryable(t *testing.T) {
	err := &VectorIndexWarmingError{Namespace: "docs"}
	if !strings.Contains(err.Error(), "docs") {
		t.Fatalf("Error() = %q, want it to name the namespace", err.Error())
	}
	if !err.IsRetryable() {
		t.Fatal("IsRetryable() = false, want true: a warming index resolves on its own")
	}
}

func TestVectorSearchQueryAndHit_FieldsRoundTrip(t *testing.T) {
	q := VectorSearchQuery{Namespace: "docs", Query: []float32{1, 2}, K: 5}
	if q.Namespace != "docs" || len(q.Query) != 2 || q.K != 5 {
		t.Fatalf("VectorSearchQuery = %+v, fields did not round-trip", q)
	}
	h := VectorSearchHit{ID: 7, Distance: 0.5}
	if h.ID != 7 || h.Distance != 0.5 {
		t.Fatalf("VectorSearchHit = %+v, fields did not round-trip", h)
	}
}

var errHomeFault = errors.New("injected home fault")

// routedHomes is a TenantHomeResolver whose answers each test sets.
type routedHomes struct {
	inHome     bool
	inHomeErr  error
	resolveErr error
	store      kvstore.KVStore
}

func (h *routedHomes) InHome(context.Context, string) (bool, error) {
	return h.inHome, h.inHomeErr
}

func (h *routedHomes) Resolve(context.Context, string) (kvstore.KVStore, error) {
	return h.store, h.resolveErr
}

func newRoutedStorage(t *testing.T, homes TenantHomeResolver) (*tenantRoutedVectorStorage, *vectorService) {
	t.Helper()
	svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger())
	require.NoError(t, err)
	vs, ok := svc.(*vectorService)
	require.True(t, ok)
	if homes != nil {
		vs.SetTenantHomeResolver(homes)
	}
	return &tenantRoutedVectorStorage{v: vs}, vs
}

// TestTenantRoutedVectorStorage_HomeRoundTrip drives every routed method
// against a tenant's home store.
func TestTenantRoutedVectorStorage_HomeRoundTrip(t *testing.T) {
	homeKV := kvstoretest.NewGuardedMemoryStore()
	r, vs := newRoutedStorage(t, &routedHomes{inHome: true, store: homeKV})
	ctx := context.Background()
	ns := scopedNamespace("acme", "docs")

	require.NoError(t, r.CreateNamespace(ctx, &vector.NamespaceInfo{Name: ns, Dimension: 2, DistanceMetric: "cosine"}))
	require.NoError(t, r.UpsertVector(ctx, ns, &vector.VectorValue{ID: 1, Embedding: []float32{1, 0}, Metadata: map[string]string{"k": "v"}}))
	require.NoError(t, r.BatchUpsertVectors(ctx, ns, []*vector.VectorValue{
		{ID: 2, Embedding: []float32{0, 1}, Metadata: map[string]string{"k": "w"}},
		{ID: 3, Embedding: []float32{1, 1}},
	}))
	got, err := r.GetVector(ctx, ns, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), got.ID)

	_, err = r.ScanByMetadata(ctx, ns, "k", "v", nil)
	require.NoError(t, err)
	_, err = r.ScanByMultipleFilters(ctx, ns, []vector.MetadataFilter{{Field: "k", Value: "w"}}, nil)
	require.NoError(t, err)
	all, err := r.ScanNamespace(ctx, ns, nil)
	require.NoError(t, err)
	require.Len(t, all, 3)

	_, err = r.UpdateNamespace(ctx, ns, &vector.NamespaceUpdate{Metadata: map[string]string{"m": "1"}})
	require.NoError(t, err)
	info, err := r.GetNamespaceInfo(ctx, ns)
	require.NoError(t, err)
	require.Equal(t, ns, info.Name)
	_, err = r.GetStats(ctx, ns)
	require.NoError(t, err)
	_, err = r.ListNamespaces(ctx)
	require.NoError(t, err)

	_, err = r.NextID(ns)
	require.NoError(t, err)
	ids, err := r.BatchAllocateIDs(ns, 2)
	require.NoError(t, err)
	require.Len(t, ids, 2)

	vs.noteHomeWrite(ctx, mustStorageFor(t, vs, "acme"), ns, nil, nil)
	require.NoError(t, r.DeleteVector(ctx, ns, 1))
	require.NoError(t, r.BatchDeleteVectors(ctx, ns, []uint64{2}))
	require.NoError(t, r.Compact(ctx, ns))
	require.NoError(t, r.CleanupTombstones(ctx, time.Hour))
	require.NoError(t, r.DeleteNamespace(ctx, ns))

	nodeNS, err := vs.storage.ListNamespaces(ctx)
	require.NoError(t, err)
	require.Empty(t, nodeNS, "home writes never reach the node-wide store")
	require.NoError(t, r.Close())
}

func mustStorageFor(t *testing.T, vs *vectorService, tenantID string) vector.Storage {
	t.Helper()
	st, err := vs.storageFor(context.Background(), tenantID)
	require.NoError(t, err)
	return st
}

// TestTenantRoutedVectorStorage_RefusesEveryMethod checks each routed method
// fails closed with a TenantVectorHomeError when the home cannot be reached.
func TestTenantRoutedVectorStorage_RefusesEveryMethod(t *testing.T) {
	ns := scopedNamespace("acme", "docs")
	calls := map[string]func(context.Context, *tenantRoutedVectorStorage) error{
		"upsert": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			return r.UpsertVector(ctx, ns, &vector.VectorValue{ID: 1, Embedding: []float32{1, 0}})
		},
		"get": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.GetVector(ctx, ns, 1)
			return err
		},
		"delete": func(ctx context.Context, r *tenantRoutedVectorStorage) error { return r.DeleteVector(ctx, ns, 1) },
		"batch upsert": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			return r.BatchUpsertVectors(ctx, ns, []*vector.VectorValue{{ID: 1, Embedding: []float32{1, 0}}})
		},
		"batch delete": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			return r.BatchDeleteVectors(ctx, ns, []uint64{1})
		},
		"scan metadata": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.ScanByMetadata(ctx, ns, "k", "v", nil)
			return err
		},
		"scan filters": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.ScanByMultipleFilters(ctx, ns, nil, nil)
			return err
		},
		"scan namespace": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.ScanNamespace(ctx, ns, nil)
			return err
		},
		"create": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			return r.CreateNamespace(ctx, &vector.NamespaceInfo{Name: ns, Dimension: 2})
		},
		"update": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.UpdateNamespace(ctx, ns, &vector.NamespaceUpdate{})
			return err
		},
		"delete namespace": func(ctx context.Context, r *tenantRoutedVectorStorage) error { return r.DeleteNamespace(ctx, ns) },
		"info": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.GetNamespaceInfo(ctx, ns)
			return err
		},
		"stats": func(ctx context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.GetStats(ctx, ns)
			return err
		},
		"next id": func(_ context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.NextID(ns)
			return err
		},
		"batch ids": func(_ context.Context, r *tenantRoutedVectorStorage) error {
			_, err := r.BatchAllocateIDs(ns, 2)
			return err
		},
		"compact": func(ctx context.Context, r *tenantRoutedVectorStorage) error { return r.Compact(ctx, ns) },
	}
	homes := map[string]TenantHomeResolver{
		"no resolver":   nil,
		"in-home fault": &routedHomes{inHomeErr: errHomeFault},
		"resolve fault": &routedHomes{inHome: true, resolveErr: errHomeFault},
		"nil store":     &routedHomes{inHome: true},
	}
	for homeName, h := range homes {
		for callName, call := range calls {
			t.Run(homeName+"/"+callName, func(t *testing.T) {
				r, _ := newRoutedStorage(t, h)
				err := call(context.Background(), r)
				homeErr, ok := errors.AsType[*TenantVectorHomeError](err)
				require.True(t, ok, "got %v", err)
				require.Equal(t, "acme", homeErr.TenantID)
			})
		}
	}
}

// TestVectorService_StorageForRoutesAndCaches covers the node-wide fallback,
// the home cache and resolver replacement.
func TestVectorService_StorageForRoutesAndCaches(t *testing.T) {
	ctx := context.Background()
	homes := &routedHomes{}
	_, vs := newRoutedStorage(t, homes)

	st, err := vs.storageFor(ctx, "acme")
	require.NoError(t, err)
	require.Same(t, vs.storage, st, "a tenant outside its home uses the node-wide store")

	homes.inHome = true
	homes.store = kvstoretest.NewGuardedMemoryStore()
	first := mustStorageFor(t, vs, "acme")
	require.NotSame(t, vs.storage, first)
	require.Same(t, first, mustStorageFor(t, vs, "acme"), "the same home store is cached")

	homes.store = kvstoretest.NewGuardedMemoryStore()
	require.NotSame(t, first, mustStorageFor(t, vs, "acme"), "a replaced home store is rebuilt")

	vs.SetTenantHomeResolver(nil)
	_, err = vs.storageFor(ctx, "acme")
	_, ok := errors.AsType[*TenantVectorHomeError](err)
	require.True(t, ok, "got %v", err)

	// noteHomeWrite ignores the node-wide store.
	vs.noteHomeWrite(ctx, vs.storage, scopedNamespace("acme", "docs"), nil, nil)
}

// TestVectorService_RaftWritesStayOutOfTheSharedShardForIsolatedTenants: a
// service built WithRaftNode proposes every write to the fixed vector
// shard, on the shared node-keyed WAL. For a tenant whose vectors live in
// an isolated home it refuses the write before proposing; a home lookup
// that fails refuses the create too (standalone and raft); a prefix-only
// tenant still proposes.
func TestVectorService_RaftWritesStayOutOfTheSharedShardForIsolatedTenants(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	newSvc := func(t *testing.T, raft bool, homes TenantHomeResolver) (*vectorService, *int) {
		t.Helper()
		proposals := 0
		opts := []VectorServiceOption{WithNodeID("node-1")}
		if raft {
			opts = append(opts, WithRaftNode(&mockRaftNode{syncProposeFn: func(context.Context, uint64, []byte) error {
				proposals++
				return nil
			}}))
		}
		svc, err := NewVectorService(vector.NewMemoryVectorStorage(), newVecTestLogger(), opts...)
		require.NoError(t, err)
		vs := svc.(*vectorService)
		vs.SetTenantHomeResolver(homes)
		return vs, &proposals
	}

	t.Run("raft_isolated_home_refused", func(t *testing.T) {
		vs, proposals := newSvc(t, true, &routedHomes{inHome: true, store: kvstoretest.NewGuardedMemoryStore()})
		_, err := vs.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2})
		var refused *RaftVectorIsolatedHomeError
		require.ErrorAs(t, err, &refused)
		require.Equal(t, "acme", refused.TenantID)
		_, err = vs.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
		require.ErrorAs(t, err, &refused)
		require.Zero(t, *proposals, "an isolated tenant's write was proposed to the shared vector shard")
	})

	for _, raft := range []bool{false, true} {
		name := "standalone"
		if raft {
			name = "raft"
		}
		t.Run(name+"_home_lookup_failure_refuses_create", func(t *testing.T) {
			vs, proposals := newSvc(t, raft, &routedHomes{inHomeErr: errHomeFault})
			_, err := vs.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2})
			var home *TenantVectorHomeError
			require.ErrorAs(t, err, &home)
			require.ErrorIs(t, err, errHomeFault)
			require.Zero(t, *proposals)
			_, err = vs.storage.GetNamespaceInfo(ctx, scopedFromContext(ctx, "docs"))
			require.ErrorIs(t, err, vector.ErrNamespaceNotFound, "the create reached the shared store")
		})
	}

	t.Run("raft_prefix_tenant_proposes", func(t *testing.T) {
		vs, proposals := newSvc(t, true, &routedHomes{inHome: false})
		_, err := vs.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2})
		var refused *RaftVectorIsolatedHomeError
		require.False(t, errors.As(err, &refused), "a prefix tenant's raft create was refused: %v", err)
		require.Equal(t, 1, *proposals)
	})
}

// priorContractKVStore is a KV store implementing the atomic contract as it
// stood before CompareAndSwap: Get, PutIfAbsent and CompareAndDelete over a
// real in-memory store. Embedding the kvstore.KVStore INTERFACE promotes only
// its methods, so the in-memory store's CompareAndSwap stays withheld.
type priorContractKVStore struct {
	kvstore.KVStore
	mem *kvstore.MemoryKVStore
}

func (s priorContractKVStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.mem.PutIfAbsent(ctx, key, value)
}

func (s priorContractKVStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return s.mem.CompareAndDelete(ctx, key, expected)
}

// TestCreateNamespace_PriorContractStrictFloorRefusesSystemCreate pins that
// a strict cluster floor written to a store without CompareAndSwap (the
// pre-upgrade contract) still refuses a system-context namespace create.
func TestCreateNamespace_PriorContractStrictFloorRefusesSystemCreate(t *testing.T) {
	ctx := context.Background()
	// The seeder writes the strict floor through the fenced multi-guard
	// batch, so it runs over the guarded in-memory store; the prior-contract
	// view shares its underlying memory store.
	guarded := kvstoretest.NewGuardedMemoryStore()
	mem := guarded.MemoryKVStore
	store := priorContractKVStore{KVStore: mem, mem: mem}
	tenants, err := tenant.NewKVTenantService(store, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	// The floor's storage key is pkg/tenant's, so tighten it through a
	// service over the full in-memory store; the record is the same bytes a
	// cluster on the prior contract persisted before the upgrade.
	seeder, err := tenant.NewKVTenantService(guarded, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService(seeder): %v", err)
	}
	if err := seeder.SetClusterIsolationPolicy(ctx, tenant.ClusterIsolationPolicyStrict); err != nil {
		t.Fatalf("seed strict floor: %v", err)
	}

	svc, err := NewVectorService(newVecMockStorage(), newVecTestLogger(), WithClusterIsolationPolicyReader(tenants))
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "test-ns", Dimension: 128})
	var required *TenantRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("CreateNamespace under a stored strict floor = %v, want *TenantRequiredError", err)
	}
}
