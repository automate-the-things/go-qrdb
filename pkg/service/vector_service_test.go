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

// Package service provides unit tests for the VectorService implementation.
package service

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// testScopedNS returns the physical (scoped) storage key for a logical
// namespace name under the system tenant. Tests that seed mock storage
// directly (bypassing the service) must use this to produce the key the
// service will look up.
func testScopedNS(logical string) string {
	return scopedNamespace(tenantid.System, logical)
}

// =============================================================================
// Mock Vector Storage for Unit Testing
// =============================================================================

// mockVectorStorage implements vector.Storage for testing.
type mockVectorStorage struct {
	mu         sync.RWMutex
	namespaces map[string]*mockNamespaceData
	vectors    map[string]map[uint64]*vector.VectorValue // namespace -> id -> vector
	idCounters map[string]uint64                         // namespace -> next ID

	// Function overrides for testing specific scenarios
	createNamespaceFn       func(ctx context.Context, info *vector.NamespaceInfo) error
	deleteNamespaceFn       func(ctx context.Context, namespace string) error
	listNamespacesFn        func(ctx context.Context) ([]vector.NamespaceInfo, error)
	getNamespaceInfoFn      func(ctx context.Context, namespace string) (*vector.NamespaceInfo, error)
	upsertVectorFn          func(ctx context.Context, namespace string, vec *vector.VectorValue) error
	getVectorFn             func(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error)
	deleteVectorFn          func(ctx context.Context, namespace string, id uint64) error
	batchUpsertVectorsFn    func(ctx context.Context, namespace string, vecs []*vector.VectorValue) error
	scanByMultipleFiltersFn func(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error)
	scanNamespaceFn         func(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error)
	compactFn               func(ctx context.Context, namespace string) error
	getStatsFn              func(ctx context.Context, namespace string) (*vector.NamespaceStats, error)
}

type mockNamespaceData struct {
	info         *vector.NamespaceInfo
	vectorCount  uint64
	totalInserts uint64
	totalDeletes uint64
}

func newMockVectorStorage() *mockVectorStorage {
	return &mockVectorStorage{
		namespaces: make(map[string]*mockNamespaceData),
		vectors:    make(map[string]map[uint64]*vector.VectorValue),
		idCounters: make(map[string]uint64),
	}
}

func (m *mockVectorStorage) UpdateNamespace(ctx context.Context, namespace string, update *vector.NamespaceUpdate) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	data, exists := m.namespaces[namespace]
	if !exists {
		return false, vector.ErrNamespaceNotFound
	}
	merged, requiresRebuild := vector.ApplyNamespaceUpdate(data.info, update)
	data.info.IndexConfig = merged.IndexConfig
	data.info.Metadata = merged.Metadata
	data.info.UpdatedAt = merged.UpdatedAt
	return requiresRebuild, nil
}

func (m *mockVectorStorage) CreateNamespace(ctx context.Context, info *vector.NamespaceInfo) error {
	if m.createNamespaceFn != nil {
		return m.createNamespaceFn(ctx, info)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[info.Name]; exists {
		return vector.ErrNamespaceExists
	}

	// Keep the record as the caller wrote it, as the real backends do: a
	// double that dropped the metric or index type would let a test of
	// either pass against the default.
	stored := *info
	stored.VectorCount = 0
	stored.CreatedAt = time.Now().UnixNano()
	stored.UpdatedAt = stored.CreatedAt
	m.namespaces[info.Name] = &mockNamespaceData{info: &stored}
	m.vectors[info.Name] = make(map[uint64]*vector.VectorValue)
	m.idCounters[info.Name] = 0

	return nil
}

func (m *mockVectorStorage) DeleteNamespace(ctx context.Context, namespace string) error {
	if m.deleteNamespaceFn != nil {
		return m.deleteNamespaceFn(ctx, namespace)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return vector.ErrNamespaceNotFound
	}

	delete(m.namespaces, namespace)
	delete(m.vectors, namespace)
	delete(m.idCounters, namespace)

	return nil
}

func (m *mockVectorStorage) ListNamespaces(ctx context.Context) ([]vector.NamespaceInfo, error) {
	if m.listNamespacesFn != nil {
		return m.listNamespacesFn(ctx)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]vector.NamespaceInfo, 0, len(m.namespaces))
	for _, nsData := range m.namespaces {
		result = append(result, *nsData.info)
	}

	return result, nil
}

func (m *mockVectorStorage) GetNamespaceInfo(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
	if m.getNamespaceInfoFn != nil {
		return m.getNamespaceInfoFn(ctx, namespace)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if nsData, exists := m.namespaces[namespace]; exists {
		info := *nsData.info
		info.VectorCount = uint64(len(m.vectors[namespace]))
		return &info, nil
	}

	return nil, vector.ErrNamespaceNotFound
}

func (m *mockVectorStorage) UpsertVector(ctx context.Context, namespace string, vec *vector.VectorValue) error {
	if m.upsertVectorFn != nil {
		return m.upsertVectorFn(ctx, namespace, vec)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return vector.ErrNamespaceNotFound
	}

	if _, stored := m.vectors[namespace][vec.ID]; !stored {
		m.namespaces[namespace].vectorCount++
	}
	m.vectors[namespace][vec.ID] = vec
	m.namespaces[namespace].totalInserts++

	return nil
}

func (m *mockVectorStorage) GetVector(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
	if m.getVectorFn != nil {
		return m.getVectorFn(ctx, namespace, id)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return nil, vector.ErrNamespaceNotFound
	}

	if vec, exists := m.vectors[namespace][id]; exists {
		return vec, nil
	}

	return nil, vector.ErrVectorNotFound
}

func (m *mockVectorStorage) DeleteVector(ctx context.Context, namespace string, id uint64) error {
	if m.deleteVectorFn != nil {
		return m.deleteVectorFn(ctx, namespace, id)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return vector.ErrNamespaceNotFound
	}

	if _, exists := m.vectors[namespace][id]; !exists {
		return vector.ErrVectorNotFound
	}

	delete(m.vectors[namespace], id)
	m.namespaces[namespace].vectorCount--
	m.namespaces[namespace].totalDeletes++

	return nil
}

func (m *mockVectorStorage) BatchUpsertVectors(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
	if m.batchUpsertVectorsFn != nil {
		return m.batchUpsertVectorsFn(ctx, namespace, vecs)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return vector.ErrNamespaceNotFound
	}

	for _, vec := range vecs {
		if _, stored := m.vectors[namespace][vec.ID]; !stored {
			m.namespaces[namespace].vectorCount++
		}
		m.vectors[namespace][vec.ID] = vec
		m.namespaces[namespace].totalInserts++
	}

	return nil
}

func (m *mockVectorStorage) BatchDeleteVectors(ctx context.Context, namespace string, ids []uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return vector.ErrNamespaceNotFound
	}

	for _, id := range ids {
		if _, exists := m.vectors[namespace][id]; exists {
			delete(m.vectors[namespace], id)
			m.namespaces[namespace].vectorCount--
			m.namespaces[namespace].totalDeletes++
		}
	}

	return nil
}

func (m *mockVectorStorage) ScanByMetadata(ctx context.Context, namespace, field, value string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return nil, vector.ErrNamespaceNotFound
	}

	result := make([]*vector.VectorValue, 0)
	for _, vec := range m.vectors[namespace] {
		if metaVal, ok := vec.Metadata[field]; ok && metaVal == value {
			result = append(result, vec)
		}
	}

	return result, nil
}

func (m *mockVectorStorage) ScanByMultipleFilters(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	if m.scanByMultipleFiltersFn != nil {
		return m.scanByMultipleFiltersFn(ctx, namespace, filters, opts)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return nil, vector.ErrNamespaceNotFound
	}

	result := make([]*vector.VectorValue, 0)
	for _, vec := range m.vectors[namespace] {
		matches := true
		for _, filter := range filters {
			metaVal, ok := vec.Metadata[filter.Field]
			if !ok || metaVal != filter.Value {
				matches = false
				break
			}
		}
		if matches {
			result = append(result, vec)
		}
	}

	// Apply pagination
	if opts != nil {
		start := opts.Offset
		if start > len(result) {
			return []*vector.VectorValue{}, nil
		}
		end := start + opts.Limit
		if end > len(result) {
			end = len(result)
		}
		result = result[start:end]
	}

	return result, nil
}

func (m *mockVectorStorage) ScanNamespace(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	if m.scanNamespaceFn != nil {
		return m.scanNamespaceFn(ctx, namespace, opts)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return nil, vector.ErrNamespaceNotFound
	}

	result := make([]*vector.VectorValue, 0, len(m.vectors[namespace]))
	for _, vec := range m.vectors[namespace] {
		result = append(result, vec)
	}

	// Apply pagination
	if opts != nil {
		start := opts.Offset
		if start > len(result) {
			return []*vector.VectorValue{}, nil
		}
		end := start + opts.Limit
		if end > len(result) {
			end = len(result)
		}
		result = result[start:end]
	}

	return result, nil
}

func (m *mockVectorStorage) GetStats(ctx context.Context, namespace string) (*vector.NamespaceStats, error) {
	if m.getStatsFn != nil {
		return m.getStatsFn(ctx, namespace)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if nsData, exists := m.namespaces[namespace]; exists {
		return &vector.NamespaceStats{
			Namespace:    namespace,
			Count:        uint64(len(m.vectors[namespace])),
			SizeBytes:    1024, // Default mock size
			TotalInserts: nsData.totalInserts,
			TotalDeletes: nsData.totalDeletes,
		}, nil
	}

	return nil, vector.ErrNamespaceNotFound
}

func (m *mockVectorStorage) NextID(namespace string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return 0, vector.ErrNamespaceNotFound
	}

	m.idCounters[namespace]++
	return m.idCounters[namespace], nil
}

func (m *mockVectorStorage) BatchAllocateIDs(namespace string, count int) ([]uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespaces[namespace]; !exists {
		return nil, vector.ErrNamespaceNotFound
	}

	result := make([]uint64, count)
	for i := 0; i < count; i++ {
		m.idCounters[namespace]++
		result[i] = m.idCounters[namespace]
	}

	return result, nil
}

func (m *mockVectorStorage) Compact(ctx context.Context, namespace string) error {
	if m.compactFn != nil {
		return m.compactFn(ctx, namespace)
	}
	return nil
}

func (m *mockVectorStorage) CleanupTombstones(ctx context.Context, olderThan time.Duration) error {
	return nil
}

func (m *mockVectorStorage) Close() error {
	return nil
}

// =============================================================================
// CreateNamespace Tests
// =============================================================================

func TestVectorService_CreateNamespace_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)
	require.NotNil(t, svc)

	req := &CreateNamespaceRequest{
		Namespace: "test-namespace",
		Dimension: 128,
		IndexConfig: map[string]string{
			"m":               "16",
			"ef_construction": "200",
		},
		Metadata: map[string]interface{}{"desc": "test"},
		ShardID:  1,
	}

	resp, err := svc.CreateNamespace(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, "test-namespace", resp.Namespace)
	assert.Equal(t, uint32(128), resp.Dimension)
	assert.True(t, resp.Success)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_CreateNamespace_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.CreateNamespace(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_CreateNamespace_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &CreateNamespaceRequest{
		Namespace: "",
		Dimension: 128,
	}

	resp, err := svc.CreateNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_CreateNamespace_ZeroDimension(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &CreateNamespaceRequest{
		Namespace: "test-namespace",
		Dimension: 0,
	}

	resp, err := svc.CreateNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "dimension must be greater than 0")
}

func TestVectorService_CreateNamespace_StorageError(t *testing.T) {
	storage := newMockVectorStorage()
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		return errors.New("storage backend failure")
	}
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &CreateNamespaceRequest{
		Namespace: "test-namespace",
		Dimension: 128,
	}

	resp, err := svc.CreateNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*VectorOperationError](t, err)
}

// =============================================================================
// DeleteNamespace Tests
// =============================================================================

func TestVectorService_DeleteNamespace_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace first
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	}))

	req := &DeleteNamespaceRequest{
		Namespace: "test-namespace",
		ShardID:   1,
	}

	resp, err := svc.DeleteNamespace(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.True(t, resp.Success)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_DeleteNamespace_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.DeleteNamespace(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_DeleteNamespace_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &DeleteNamespaceRequest{
		Namespace: "",
	}

	resp, err := svc.DeleteNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_DeleteNamespace_NotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &DeleteNamespaceRequest{
		Namespace: "nonexistent-namespace",
	}

	resp, err := svc.DeleteNamespace(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// ListNamespaces Tests
// =============================================================================

func TestVectorService_ListNamespaces_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create multiple namespaces
	for i := 0; i < 5; i++ {
		require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
			Name:      "namespace-" + string(rune('a'+i)),
			Dimension: 128,
		}))
	}

	req := &ListNamespacesRequest{
		Limit: 10,
	}

	resp, err := svc.ListNamespaces(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, 5, resp.TotalCount)
	assert.Len(t, resp.Namespaces, 5)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_ListNamespaces_WithPrefix(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespaces with different prefixes
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      "prod-namespace-1",
		Dimension: 128,
	}))
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      "prod-namespace-2",
		Dimension: 128,
	}))
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      "dev-namespace-1",
		Dimension: 128,
	}))

	req := &ListNamespacesRequest{
		Prefix: "prod",
		Limit:  10,
	}

	resp, err := svc.ListNamespaces(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, 2, resp.TotalCount)
	assert.Len(t, resp.Namespaces, 2)
}

func TestVectorService_ListNamespaces_Empty(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &ListNamespacesRequest{}

	resp, err := svc.ListNamespaces(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, 0, resp.TotalCount)
	assert.Empty(t, resp.Namespaces)
}

func TestVectorService_ListNamespaces_WithPagination(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create 10 namespaces
	for i := 0; i < 10; i++ {
		_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
			Name:      "namespace-" + string(rune('a'+i)),
			Dimension: 128,
		})
	}

	req := &ListNamespacesRequest{
		Limit:  5,
		Offset: 0,
	}

	resp, err := svc.ListNamespaces(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, 10, resp.TotalCount)
	assert.Len(t, resp.Namespaces, 5)
}

// =============================================================================
// GetNamespaceInfo Tests
// =============================================================================

func TestVectorService_GetNamespaceInfo_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	req := &GetNamespaceInfoRequest{
		Namespace: "test-namespace",
		ShardID:   1,
	}

	resp, err := svc.GetNamespaceInfo(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, "test-namespace", resp.Namespace)
	assert.Equal(t, uint32(128), resp.Dimension)
	assert.Equal(t, "HNSW", resp.IndexType)
}

func TestVectorService_GetNamespaceInfo_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.GetNamespaceInfo(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_GetNamespaceInfo_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetNamespaceInfoRequest{
		Namespace: "",
	}

	resp, err := svc.GetNamespaceInfo(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_GetNamespaceInfo_NotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetNamespaceInfoRequest{
		Namespace: "nonexistent-namespace",
	}

	resp, err := svc.GetNamespaceInfo(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*NamespaceNotFoundError](t, err)
}

// =============================================================================
// UpsertVector Tests
// =============================================================================

func TestVectorService_UpsertVector_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace first
	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	})

	req := &UpsertVectorRequest{
		Namespace: "test-namespace",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
		Metadata:  map[string]interface{}{"type": "test"},
		ShardID:   1,
	}

	resp, err := svc.UpsertVector(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, uint64(1), resp.ID)
	assert.Equal(t, uint64(1), resp.Version)
	assert.True(t, resp.Success)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_UpsertVector_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.UpsertVector(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_UpsertVector_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &UpsertVectorRequest{
		Namespace: "",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	}

	resp, err := svc.UpsertVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_UpsertVector_ZeroID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &UpsertVectorRequest{
		Namespace: "test-namespace",
		ID:        0,
		Vector:    []float32{1.0, 2.0, 3.0},
	}

	resp, err := svc.UpsertVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "ID must be greater than 0")
}

func TestVectorService_UpsertVector_EmptyVector(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &UpsertVectorRequest{
		Namespace: "test-namespace",
		ID:        1,
		Vector:    []float32{},
	}

	resp, err := svc.UpsertVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "vector is required")
}

func TestVectorService_UpsertVector_NamespaceNotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &UpsertVectorRequest{
		Namespace: "nonexistent-namespace",
		ID:        1,
		Vector:    []float32{1.0, 2.0, 3.0},
	}

	resp, err := svc.UpsertVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*NamespaceNotFoundError](t, err)
}

// =============================================================================
// GetVector Tests
// =============================================================================

func TestVectorService_GetVector_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace and insert vector
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	}))
	require.NoError(t, storage.UpsertVector(context.Background(), testScopedNS("test-namespace"), &vector.VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0},
		Metadata:  map[string]string{"type": "test"},
		Version:   1,
	}))

	req := &GetVectorRequest{
		Namespace:       "test-namespace",
		ID:              1,
		IncludeVector:   true,
		IncludeMetadata: true,
		ShardID:         1,
	}

	resp, err := svc.GetVector(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, uint64(1), resp.ID)
	assert.True(t, resp.Found)
	assert.NotNil(t, resp.Vector)
	assert.NotNil(t, resp.Metadata)
}

func TestVectorService_GetVector_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.GetVector(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_GetVector_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetVectorRequest{
		Namespace: "",
		ID:        1,
	}

	resp, err := svc.GetVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_GetVector_ZeroID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetVectorRequest{
		Namespace: "test-namespace",
		ID:        0,
	}

	resp, err := svc.GetVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "ID must be greater than 0")
}

func TestVectorService_GetVector_NotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	})

	req := &GetVectorRequest{
		Namespace: "test-namespace",
		ID:        999,
	}

	resp, err := svc.GetVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*VectorNotFoundError](t, err)
}

// =============================================================================
// DeleteVector Tests
// =============================================================================

func TestVectorService_DeleteVector_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace and insert vector
	require.NoError(t, storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	}))
	require.NoError(t, storage.UpsertVector(context.Background(), testScopedNS("test-namespace"), &vector.VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0},
	}))

	req := &DeleteVectorRequest{
		Namespace: "test-namespace",
		ID:        1,
		ShardID:   1,
	}

	resp, err := svc.DeleteVector(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.True(t, resp.Success)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_DeleteVector_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.DeleteVector(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_DeleteVector_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &DeleteVectorRequest{
		Namespace: "",
		ID:        1,
	}

	resp, err := svc.DeleteVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_DeleteVector_ZeroID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &DeleteVectorRequest{
		Namespace: "test-namespace",
		ID:        0,
	}

	resp, err := svc.DeleteVector(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "ID must be greater than 0")
}

// =============================================================================
// BatchUpsert Tests
// =============================================================================

func TestVectorService_BatchUpsert_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	})

	vectors := []*VectorData{
		{
			ID:       1,
			Vector:   []float32{1.0, 2.0, 3.0},
			Metadata: map[string]interface{}{"type": "test1"},
		},
		{
			ID:       2,
			Vector:   []float32{4.0, 5.0, 6.0},
			Metadata: map[string]interface{}{"type": "test2"},
		},
	}

	req := &BatchUpsertRequest{
		Namespace: "test-namespace",
		Vectors:   vectors,
		ShardID:   1,
	}

	resp, err := svc.BatchUpsert(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.True(t, resp.Success)
	assert.Equal(t, 2, resp.InsertedCount)
	assert.Len(t, resp.IDs, 2)
	assert.Len(t, resp.Versions, 2)
}

func TestVectorService_BatchUpsert_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.BatchUpsert(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_BatchUpsert_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &BatchUpsertRequest{
		Namespace: "",
		Vectors:   []*VectorData{{ID: 1, Vector: []float32{1.0}}},
	}

	resp, err := svc.BatchUpsert(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_BatchUpsert_EmptyVectors(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &BatchUpsertRequest{
		Namespace: "test-namespace",
		Vectors:   []*VectorData{},
	}

	resp, err := svc.BatchUpsert(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "vectors is required")
}

// =============================================================================
// SearchSimilar Tests
// =============================================================================

func TestVectorService_SearchSimilar_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace and insert vectors
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	})

	// Create namespace through service to ensure HNSW index is created
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "search-namespace",
		Dimension: 3,
		ShardID:   1,
	})
	require.NoError(t, err)

	// Insert some vectors
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "search-namespace",
		ID:        1,
		Vector:    []float32{1.0, 0.0, 0.0},
		ShardID:   1,
	})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "search-namespace",
		ID:        2,
		Vector:    []float32{0.0, 1.0, 0.0},
		ShardID:   1,
	})
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:       "search-namespace",
		QueryVector:     []float32{1.0, 0.0, 0.0},
		K:               2,
		EfSearch:        50,
		IncludeVectors:  true,
		IncludeMetadata: true,
		ShardID:         1,
	}

	resp, err := svc.SearchSimilar(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.NotEmpty(t, resp.Results)
	assert.NotZero(t, resp.Timestamp)
	assert.NotZero(t, resp.QueryDuration)
}

func TestVectorService_SearchSimilar_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.SearchSimilar(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_SearchSimilar_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "",
		QueryVector: []float32{1.0, 2.0, 3.0},
		K:           5,
	}

	resp, err := svc.SearchSimilar(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_SearchSimilar_EmptyQueryVector(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "test-namespace",
		QueryVector: []float32{},
		K:           5,
	}

	resp, err := svc.SearchSimilar(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "query vector is required")
}

func TestVectorService_SearchSimilar_ZeroK(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "test-namespace",
		QueryVector: []float32{1.0, 2.0, 3.0},
		K:           0,
	}

	resp, err := svc.SearchSimilar(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "k must be greater than 0")
}

// =============================================================================
// SearchByMetadata Tests
// =============================================================================

func TestVectorService_SearchByMetadata_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace and insert vectors
	ctx := context.Background()
	require.NoError(t, storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	}))
	require.NoError(t, storage.UpsertVector(ctx, testScopedNS("test-namespace"), &vector.VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0},
		Metadata:  map[string]string{"category": "A"},
	}))
	require.NoError(t, storage.UpsertVector(ctx, testScopedNS("test-namespace"), &vector.VectorValue{
		ID:        2,
		Embedding: []float32{4.0, 5.0, 6.0},
		Metadata:  map[string]string{"category": "B"},
	}))

	req := &SearchByMetadataRequest{
		Namespace:       "test-namespace",
		Filters:         map[string]interface{}{"category": "A"},
		Limit:           10,
		IncludeVectors:  true,
		IncludeMetadata: true,
		ShardID:         1,
	}

	resp, err := svc.SearchByMetadata(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.NotEmpty(t, resp.Results)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_SearchByMetadata_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.SearchByMetadata(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_SearchByMetadata_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &SearchByMetadataRequest{
		Namespace: "",
		Filters:   map[string]interface{}{"key": "value"},
	}

	resp, err := svc.SearchByMetadata(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

// =============================================================================
// HybridSearch Tests
// =============================================================================

func TestVectorService_HybridSearch_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace through service
	ctx := context.Background()
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "hybrid-namespace",
		Dimension: 3,
		ShardID:   1,
	})
	require.NoError(t, err)

	// Insert vectors with metadata
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "hybrid-namespace",
		ID:        1,
		Vector:    []float32{1.0, 0.0, 0.0},
		Metadata:  map[string]interface{}{"category": "A"},
		ShardID:   1,
	})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "hybrid-namespace",
		ID:        2,
		Vector:    []float32{0.9, 0.1, 0.0},
		Metadata:  map[string]interface{}{"category": "A"},
		ShardID:   1,
	})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "hybrid-namespace",
		ID:        3,
		Vector:    []float32{0.8, 0.2, 0.0},
		Metadata:  map[string]interface{}{"category": "B"},
		ShardID:   1,
	})
	require.NoError(t, err)

	req := &HybridSearchRequest{
		Namespace:       "hybrid-namespace",
		QueryVector:     []float32{1.0, 0.0, 0.0},
		K:               2,
		EfSearch:        50,
		MetadataFilter:  map[string]interface{}{"category": "A"},
		IncludeVectors:  true,
		IncludeMetadata: true,
		ShardID:         1,
	}

	resp, err := svc.HybridSearch(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.NotZero(t, resp.Timestamp)
	assert.NotZero(t, resp.QueryDuration)
}

// =============================================================================
// RebuildIndex Tests
// =============================================================================

func TestVectorService_RebuildIndex_Sync_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace and add vectors
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:        testScopedNS("test-namespace"),
		Dimension:   3,
		VectorCount: 2,
	})
	_ = storage.UpsertVector(ctx, testScopedNS("test-namespace"), &vector.VectorValue{
		ID:        1,
		Embedding: []float32{1.0, 2.0, 3.0},
	})

	req := &RebuildIndexRequest{
		Namespace: "test-namespace",
		Async:     false,
		ShardID:   1,
	}

	resp, err := svc.RebuildIndex(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.NotEmpty(t, resp.JobID)
	assert.True(t, resp.Success)
	assert.Equal(t, "completed", resp.Status)
}

func TestVectorService_RebuildIndex_Async_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:        testScopedNS("test-namespace"),
		Dimension:   3,
		VectorCount: 2,
	})

	req := &RebuildIndexRequest{
		Namespace: "test-namespace",
		Async:     true,
		ShardID:   1,
	}

	resp, err := svc.RebuildIndex(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.NotEmpty(t, resp.JobID)
	assert.Equal(t, "in_progress", resp.Status)
	assert.False(t, resp.Success)
}

func TestVectorService_RebuildIndex_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.RebuildIndex(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_RebuildIndex_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &RebuildIndexRequest{
		Namespace: "",
	}

	resp, err := svc.RebuildIndex(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_RebuildIndex_NamespaceNotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &RebuildIndexRequest{
		Namespace: "nonexistent-namespace",
	}

	resp, err := svc.RebuildIndex(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*NamespaceNotFoundError](t, err)
}

// =============================================================================
// GetRebuildProgress Tests
// =============================================================================

func TestVectorService_GetRebuildProgress_ByJobID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:        testScopedNS("test-namespace"),
		Dimension:   128,
		VectorCount: 1000,
	})

	// Start async rebuild
	rebuildReq := &RebuildIndexRequest{
		Namespace: "test-namespace",
		Async:     true,
	}
	rebuildResp, err := svc.RebuildIndex(ctx, rebuildReq)
	require.NoError(t, err)
	assert.NotEmpty(t, rebuildResp.JobID)

	// Get progress by job ID
	req := &GetRebuildProgressRequest{
		JobID: rebuildResp.JobID,
	}
	resp, err := svc.GetRebuildProgress(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, rebuildResp.JobID, resp.JobID)
	assert.Equal(t, "test-namespace", resp.Namespace)
	assert.NotZero(t, resp.StartedAt)
}

func TestVectorService_GetRebuildProgress_ByNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:        testScopedNS("test-namespace"),
		Dimension:   128,
		VectorCount: 1000,
	})

	// Start async rebuild
	rebuildReq := &RebuildIndexRequest{
		Namespace: "test-namespace",
		Async:     true,
	}
	rebuildResp, err := svc.RebuildIndex(ctx, rebuildReq)
	require.NoError(t, err)

	// Get progress by namespace
	req := &GetRebuildProgressRequest{
		Namespace: "test-namespace",
	}
	resp, err := svc.GetRebuildProgress(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, rebuildResp.JobID, resp.JobID)
	assert.Equal(t, "test-namespace", resp.Namespace)
}

func TestVectorService_GetRebuildProgress_Completed(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:        testScopedNS("test-namespace"),
		Dimension:   128,
		VectorCount: 100,
	})

	// Start sync rebuild (will complete immediately)
	rebuildReq := &RebuildIndexRequest{
		Namespace: "test-namespace",
		Async:     false,
	}
	rebuildResp, err := svc.RebuildIndex(ctx, rebuildReq)
	require.NoError(t, err)
	assert.Equal(t, "completed", rebuildResp.Status)

	// Get progress
	req := &GetRebuildProgressRequest{
		JobID: rebuildResp.JobID,
	}
	resp, err := svc.GetRebuildProgress(ctx, req)

	require.NoError(t, err)
	assert.Equal(t, "completed", resp.Status)
	assert.Equal(t, 100.0, resp.PercentComplete)
	assert.NotZero(t, resp.CompletedAt)
}

func TestVectorService_GetRebuildProgress_NotFound_ByJobID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetRebuildProgressRequest{
		JobID: "nonexistent-job-id",
	}
	resp, err := svc.GetRebuildProgress(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "rebuild job not found")
}

func TestVectorService_GetRebuildProgress_NotFound_ByNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetRebuildProgressRequest{
		Namespace: "nonexistent-namespace",
	}
	resp, err := svc.GetRebuildProgress(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "rebuild job not found")
}

func TestVectorService_GetRebuildProgress_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.GetRebuildProgress(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_GetRebuildProgress_EmptyRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetRebuildProgressRequest{}
	resp, err := svc.GetRebuildProgress(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "job_id or namespace is required")
}

func TestVectorService_GetRebuildProgress_EstimatedTimeRemaining(t *testing.T) {
	// The synctest bubble freezes the clock, so time.Since(StartedAt) is
	// exactly the 1 s the job is seeded with: 2500 vectors in 1000 ms is
	// 2.5 vectors/ms, and the 7500 left take 3000 ms.
	synctest.Test(t, func(t *testing.T) {
		svc, err := NewVectorService(newMockVectorStorage(), newMockLogger())
		require.NoError(t, err)
		vs := svc.(*vectorService)
		ctx := context.Background()
		now := time.Now()
		completedAt := now

		vs.jobMu.Lock()
		vs.rebuildJobs["running-job"] = &RebuildJobState{
			JobID:            "running-job",
			Namespace:        testScopedNS("test-namespace"),
			InProgress:       true,
			TotalVectors:     10000,
			VectorsProcessed: 2500,
			StartedAt:        now.Add(-time.Second),
		}
		vs.rebuildJobs["completed-job"] = &RebuildJobState{
			JobID:            "completed-job",
			Namespace:        testScopedNS("test-namespace"),
			TotalVectors:     10000,
			VectorsProcessed: 10000,
			StartedAt:        now.Add(-time.Second),
			CompletedAt:      &completedAt,
		}
		vs.rebuildJobs["unstarted-job"] = &RebuildJobState{
			JobID:        "unstarted-job",
			Namespace:    testScopedNS("test-namespace"),
			InProgress:   true,
			TotalVectors: 10000,
			StartedAt:    now.Add(-time.Second),
		}
		vs.jobMu.Unlock()

		resp, err := svc.GetRebuildProgress(ctx, &GetRebuildProgressRequest{JobID: "running-job"})
		require.NoError(t, err)
		assert.Equal(t, "running", resp.Status)
		assert.Equal(t, int64(1000), resp.ElapsedTimeMs)
		assert.Equal(t, int64(3000), resp.EstimatedTimeRemainingMs)
		assert.InDelta(t, 25.0, resp.PercentComplete, 1e-9)

		resp, err = svc.GetRebuildProgress(ctx, &GetRebuildProgressRequest{JobID: "completed-job"})
		require.NoError(t, err)
		assert.Equal(t, "completed", resp.Status)
		assert.Equal(t, int64(0), resp.EstimatedTimeRemainingMs)

		resp, err = svc.GetRebuildProgress(ctx, &GetRebuildProgressRequest{JobID: "unstarted-job"})
		require.NoError(t, err)
		assert.Equal(t, "running", resp.Status)
		assert.Equal(t, int64(0), resp.EstimatedTimeRemainingMs)
	})
}

// =============================================================================
// GetIndexStats Tests
// =============================================================================

func TestVectorService_GetIndexStats_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	req := &GetIndexStatsRequest{
		Namespace: "test-namespace",
		ShardID:   1,
	}

	resp, err := svc.GetIndexStats(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, "test-namespace", resp.Namespace)
	assert.Equal(t, "HNSW", resp.IndexType)
	assert.Equal(t, uint32(128), resp.Dimension)
	assert.NotNil(t, resp.SearchPerformance)
	assert.NotZero(t, resp.Timestamp)
}

func TestVectorService_GetIndexStats_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	resp, err := svc.GetIndexStats(context.Background(), nil)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "request cannot be nil")
}

func TestVectorService_GetIndexStats_MissingNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetIndexStatsRequest{
		Namespace: "",
	}

	resp, err := svc.GetIndexStats(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "namespace is required")
}

func TestVectorService_GetIndexStats_NamespaceNotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	req := &GetIndexStatsRequest{
		Namespace: "nonexistent-namespace",
	}

	resp, err := svc.GetIndexStats(context.Background(), req)

	require.Error(t, err)
	assert.Nil(t, resp)
	requireErrorAs[*NamespaceNotFoundError](t, err)
}

// =============================================================================
// Service Construction Tests
// =============================================================================

func TestNewVectorService_NilStorage(t *testing.T) {
	logger := newMockLogger()

	svc, err := NewVectorService(nil, logger)

	require.Error(t, err)
	assert.Nil(t, svc)
	assert.Contains(t, err.Error(), "storage is required")
}

func TestNewVectorService_NilLogger(t *testing.T) {
	storage := newMockVectorStorage()

	svc, err := NewVectorService(storage, nil)

	require.Error(t, err)
	assert.Nil(t, svc)
	assert.Contains(t, err.Error(), "logger is required")
}

func TestNewVectorService_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	svc, err := NewVectorService(storage, logger)

	require.NoError(t, err)
	assert.NotNil(t, svc)
}

func TestNewVectorService_LoadsExistingNamespaces(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()

	// Create namespaces before service initialization
	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      "namespace-1",
		Dimension: 128,
	})
	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      "namespace-2",
		Dimension: 256,
	})

	svc, err := NewVectorService(storage, logger)

	require.NoError(t, err)
	assert.NotNil(t, svc)

	// Verify namespaces are loaded
	resp, err := svc.ListNamespaces(context.Background(), &ListNamespacesRequest{})
	require.NoError(t, err)
	assert.Equal(t, 2, resp.TotalCount)
}

// =============================================================================
// Context Cancellation Tests
// =============================================================================

func TestVectorService_CreateNamespace_ContextCanceled(t *testing.T) {
	storage := newMockVectorStorage()
	storage.createNamespaceFn = func(ctx context.Context, info *vector.NamespaceInfo) error {
		return ctx.Err()
	}
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	req := &CreateNamespaceRequest{
		Namespace: "test-namespace",
		Dimension: 128,
	}

	resp, err := svc.CreateNamespace(ctx, req)

	require.Error(t, err)
	assert.Nil(t, resp)
}

// =============================================================================
// Edge Cases and Additional Coverage
// =============================================================================

func TestVectorService_SearchSimilar_WithMinScore(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace: "filter-namespace",
		Dimension: 3,
		ShardID:   1,
	})
	require.NoError(t, err)

	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: "filter-namespace",
		ID:        1,
		Vector:    []float32{1.0, 0.0, 0.0},
		ShardID:   1,
	})
	require.NoError(t, err)

	req := &SearchSimilarRequest{
		Namespace:   "filter-namespace",
		QueryVector: []float32{1.0, 0.0, 0.0},
		K:           5,
		MinScore:    0.5, // Filter by minimum score
		ShardID:     1,
	}

	resp, err := svc.SearchSimilar(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
}

func TestVectorService_BatchUpsert_LargeBatch(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	// Create namespace
	_ = storage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	})

	// Create 100 vectors
	vectors := make([]*VectorData, 100)
	for i := 0; i < 100; i++ {
		vectors[i] = &VectorData{
			ID:     uint64(i + 1),
			Vector: []float32{float32(i), float32(i + 1), float32(i + 2)},
		}
	}

	req := &BatchUpsertRequest{
		Namespace: "test-namespace",
		Vectors:   vectors,
		ShardID:   1,
	}

	resp, err := svc.BatchUpsert(context.Background(), req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, 100, resp.InsertedCount)
}

func TestVectorService_SearchByMetadata_WithPagination(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 3,
	})

	// Insert multiple vectors with same metadata
	for i := 0; i < 10; i++ {
		_ = storage.UpsertVector(ctx, testScopedNS("test-namespace"), &vector.VectorValue{
			ID:        uint64(i + 1),
			Embedding: []float32{float32(i), float32(i), float32(i)},
			Metadata:  map[string]string{"category": "A"},
		})
	}

	req := &SearchByMetadataRequest{
		Namespace: "test-namespace",
		Filters:   map[string]interface{}{"category": "A"},
		Limit:     5,
		Offset:    0,
		ShardID:   1,
	}

	resp, err := svc.SearchByMetadata(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Len(t, resp.Results, 5)
}

func TestVectorService_RebuildIndex_WithCustomConfig(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:        testScopedNS("test-namespace"),
		Dimension:   3,
		VectorCount: 2,
	})

	req := &RebuildIndexRequest{
		Namespace: "test-namespace",
		IndexConfig: map[string]string{
			"m":               "32",
			"ef_construction": "400",
		},
		Async:   false,
		ShardID: 1,
	}

	resp, err := svc.RebuildIndex(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.True(t, resp.Success)
}

// =============================================================================
// Compaction Tests
// =============================================================================

func TestVectorService_CompactNamespace_Success(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	req := &CompactNamespaceRequest{
		Namespace: "test-namespace",
		Async:     false,
	}

	resp, err := svc.CompactNamespace(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.True(t, resp.Success)
	assert.NotEmpty(t, resp.OperationID)
	assert.Greater(t, resp.StartedAt, int64(0))
	assert.NotNil(t, resp.CompletedAt)
}

func TestVectorService_CompactNamespace_Async(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	req := &CompactNamespaceRequest{
		Namespace: "test-namespace",
		Async:     true,
	}

	resp, err := svc.CompactNamespace(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.False(t, resp.Success) // Async returns false until complete
	assert.NotEmpty(t, resp.OperationID)
	assert.Greater(t, resp.StartedAt, int64(0))

	// Poll progress until the background compaction completes.
	progressReq := &GetCompactionProgressRequest{
		OperationID: resp.OperationID,
	}
	var progressResp *GetCompactionProgressResponse
	require.Eventually(t, func() bool {
		progressResp, err = svc.GetCompactionProgress(ctx, progressReq)
		return err == nil && !progressResp.InProgress
	}, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, float64(100), progressResp.PercentComplete)
}

func TestVectorService_CompactNamespace_NamespaceNotFound(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	req := &CompactNamespaceRequest{
		Namespace: "nonexistent-namespace",
		Async:     false,
	}

	resp, err := svc.CompactNamespace(ctx, req)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_CompactNamespace_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	resp, err := svc.CompactNamespace(ctx, nil)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_CompactNamespace_EmptyNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	req := &CompactNamespaceRequest{
		Namespace: "",
		Async:     false,
	}

	resp, err := svc.CompactNamespace(ctx, req)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_CompactNamespace_StorageError(t *testing.T) {
	storage := newMockVectorStorage()
	storage.compactFn = func(ctx context.Context, namespace string) error {
		return errors.New("storage compaction error")
	}
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	req := &CompactNamespaceRequest{
		Namespace: "test-namespace",
		Async:     false,
	}

	resp, err := svc.CompactNamespace(ctx, req)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_GetCompactionProgress_ByOperationID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	// First compact to create a job
	compactReq := &CompactNamespaceRequest{
		Namespace: "test-namespace",
		Async:     false,
	}
	compactResp, err := svc.CompactNamespace(ctx, compactReq)
	require.NoError(t, err)

	// Get progress by operation ID
	req := &GetCompactionProgressRequest{
		OperationID: compactResp.OperationID,
	}

	resp, err := svc.GetCompactionProgress(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, compactResp.OperationID, resp.OperationID)
	assert.Equal(t, "test-namespace", resp.Namespace)
	assert.False(t, resp.InProgress)
	assert.Equal(t, float64(100), resp.PercentComplete)
}

func TestVectorService_GetCompactionProgress_ByNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	// First compact to create a job
	compactReq := &CompactNamespaceRequest{
		Namespace: "test-namespace",
		Async:     false,
	}
	_, err = svc.CompactNamespace(ctx, compactReq)
	require.NoError(t, err)

	// Get progress by namespace
	req := &GetCompactionProgressRequest{
		Namespace: "test-namespace",
	}

	resp, err := svc.GetCompactionProgress(ctx, req)

	require.NoError(t, err)
	assert.NotNil(t, resp)
	assert.Equal(t, "test-namespace", resp.Namespace)
	assert.False(t, resp.InProgress)
}

func TestVectorService_GetCompactionProgress_NotFound_ByOperationID(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	req := &GetCompactionProgressRequest{
		OperationID: "nonexistent-operation-id",
	}

	resp, err := svc.GetCompactionProgress(ctx, req)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_GetCompactionProgress_NotFound_ByNamespace(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	req := &GetCompactionProgressRequest{
		Namespace: "nonexistent-namespace",
	}

	resp, err := svc.GetCompactionProgress(ctx, req)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_GetCompactionProgress_NilRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	resp, err := svc.GetCompactionProgress(ctx, nil)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_GetCompactionProgress_EmptyRequest(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()

	req := &GetCompactionProgressRequest{}

	resp, err := svc.GetCompactionProgress(ctx, req)

	assert.Nil(t, resp)
	assert.Error(t, err)
}

func TestVectorService_CompactNamespace_MultipleOperations(t *testing.T) {
	storage := newMockVectorStorage()
	logger := newMockLogger()
	svc, err := NewVectorService(storage, logger)
	require.NoError(t, err)

	ctx := context.Background()
	_ = storage.CreateNamespace(ctx, &vector.NamespaceInfo{
		Name:      testScopedNS("test-namespace"),
		Dimension: 128,
	})

	// Run multiple compactions
	var operationIDs []string
	for i := 0; i < 3; i++ {
		req := &CompactNamespaceRequest{
			Namespace: "test-namespace",
			Async:     false,
		}
		resp, err := svc.CompactNamespace(ctx, req)
		require.NoError(t, err)
		operationIDs = append(operationIDs, resp.OperationID)
	}

	// Each operation should have a unique ID
	assert.Len(t, operationIDs, 3)
	assert.NotEqual(t, operationIDs[0], operationIDs[1])
	assert.NotEqual(t, operationIDs[1], operationIDs[2])

	// Getting progress by namespace should return the most recent job
	req := &GetCompactionProgressRequest{
		Namespace: "test-namespace",
	}
	resp, err := svc.GetCompactionProgress(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, operationIDs[2], resp.OperationID)
}

// These tests create namespaces and store vectors, which needs the vector
// engine; without the qrdb_vector tag the engine stubs refuse with "vector
// support not compiled". The home fakes they use live in vector_home_test.go,
// which builds in every tag set.

func exerciseVectorNamespace(t *testing.T, ctx context.Context, svc VectorService) {
	t.Helper()
	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}})
	require.NoError(t, err)
	_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 2, Vector: []float32{0, 1}})
	require.NoError(t, err)

	got, err := svc.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1, IncludeVector: true, IncludeMetadata: true})
	require.NoError(t, err)
	require.True(t, got.Found)

	res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1})
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(1), res.Results[0].ID)

	list, err := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	require.NoError(t, err)
	require.Len(t, list.Namespaces, 1)
	require.Equal(t, "docs", list.Namespaces[0].Namespace)
}

func TestVectorService_IsolatedTenantVectorsLiveInHomeStore(t *testing.T) {
	homes := newFakeVectorHomes()
	svc, nodeWide := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	exerciseVectorNamespace(t, ctx, svc)

	home := homes.home("acme")
	require.NotNil(t, home, "acme's home store was resolved")
	keys := vectorHomeKeys(t, home)
	require.NotEmpty(t, keys)
	for _, k := range keys {
		require.True(t, strings.HasPrefix(k, tenantVectorHomePrefix), "key %q outside the vector keyspace", k)
	}
	nodeNS, err := nodeWide.ListNamespaces(context.Background())
	require.NoError(t, err)
	require.Empty(t, nodeNS, "the node-wide store holds no namespace of an isolated tenant")

	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "docs", ID: 2})
	require.NoError(t, err)
	_, err = svc.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.Empty(t, vectorHomeKeys(t, home), "deleting the namespace leaves no vector key in the home store")
}

// TestVectorService_CachedSearchRunsTheHomeCheck: once a namespace's index is
// cached, a search for a tenant its home refuses is refused, as the first
// search would be.
func TestVectorService_CachedSearchRunsTheHomeCheck(t *testing.T) {
	homes := newFakeVectorHomes()
	svc, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	exerciseVectorNamespace(t, ctx, svc)

	homes.mu.Lock()
	homes.resolveErr = errors.New("home unavailable")
	homes.mu.Unlock()
	search := &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1}
	_, err := svc.SearchSimilar(ctx, search)
	var homeErr *TenantVectorHomeError
	require.ErrorAs(t, err, &homeErr, "a cached search for a refused tenant")
	_, err = svc.SearchByID(ctx, &SearchByIDRequest{Namespace: "docs", ID: 1, K: 1})
	require.ErrorAs(t, err, &homeErr, "a cached search by ID for a refused tenant")
}

// TestVectorHome_ReplicaSearchSeesWritesFromAnotherNode: two nodes serve one
// replicated home; a search on one node, after it cached the namespace's
// index, sees the vectors the other node wrote and not those it deleted.
func TestVectorHome_ReplicaSearchSeesWritesFromAnotherNode(t *testing.T) {
	homes := newFakeVectorHomes()
	nodeA, _ := newHomedVectorService(t, homes)
	nodeB, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	require.NoError(t, err)

	search := &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1}
	res, err := nodeB.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(1), res.Results[0].ID)

	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 2, Vector: []float32{1, 0}})
	require.NoError(t, err)
	res, err = nodeB.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(2), res.Results[0].ID, "node B sees the vector node A wrote")

	_, err = nodeA.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "docs", ID: 2})
	require.NoError(t, err)
	res, err = nodeB.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(1), res.Results[0].ID, "node B no longer finds the vector node A deleted")

	_, err = nodeB.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 3, Vector: []float32{1, 0.1}})
	require.NoError(t, err)
	res, err = nodeB.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(3), res.Results[0].ID, "a node sees its own write")
	res, err = nodeA.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(3), res.Results[0].ID, "node A sees the vector node B wrote")
}

// sharedHome places every tenant in one home store, kv: two services on
// one sharedHome are two replicas of that tenant's home.
type sharedHome struct{ kv kvstore.KVStore }

func (h sharedHome) InHome(context.Context, string) (bool, error) { return true, nil }

func (h sharedHome) Resolve(context.Context, string) (kvstore.KVStore, error) { return h.kv, nil }

// vectorReadHookKV runs onVectorRead once, at the first read of a stored
// vector key of the home's vector view.
type vectorReadHookKV struct {
	*kvstoretest.GuardedMemoryStore
	onVectorRead func()
}

func (k *vectorReadHookKV) Get(ctx context.Context, key string) ([]byte, error) {
	if hook := k.onVectorRead; hook != nil && strings.HasPrefix(key, tenantVectorHomePrefix+"v/") {
		k.onVectorRead = nil
		hook()
	}
	return k.GuardedMemoryStore.Get(ctx, key)
}

// TestVectorHome_ConcurrentMetadataMergesAcrossReplicasAllSurvive is the
// Codex P1 at vector.go:3623: merges of one vector's metadata on two
// replicas of a home store, at once, each keep the other's keys.
func TestVectorHome_ConcurrentMetadataMergesAcrossReplicasAllSurvive(t *testing.T) {
	home := sharedHome{kv: kvstoretest.NewGuardedMemoryStore()}
	nodeA, _ := newHomedVectorService(t, home)
	nodeB, _ := newHomedVectorService(t, home)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}, Metadata: map[string]interface{}{"base": "0", "drop": "x"}})
	require.NoError(t, err)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		node := nodeA
		if i%2 == 1 {
			node = nodeB
		}
		wg.Add(1)
		go func(node VectorService, key string) {
			defer wg.Done()
			_, err := node.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{
				Namespace: "docs", ID: 1, MergeMetadata: true,
				Metadata: map[string]interface{}{key: "1"}, DeleteKeys: []string{"drop"},
			})
			assert.NoError(t, err)
		}(node, fmt.Sprintf("k%d", i))
	}
	wg.Wait()

	got, err := nodeB.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1, IncludeVector: true, IncludeMetadata: true})
	require.NoError(t, err)
	require.Len(t, got.Metadata, 17, "base and k0..k15, drop deleted: %v", got.Metadata)
	require.Equal(t, "0", got.Metadata["base"])
	for i := 0; i < 16; i++ {
		require.Equal(t, "1", got.Metadata[fmt.Sprintf("k%d", i)])
	}
	require.Equal(t, []float32{0, 1}, got.Vector, "a metadata update keeps the embedding")

	// A replace (no merge) leaves only the request's metadata.
	_, err = nodeA.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{Namespace: "docs", ID: 1, Metadata: map[string]interface{}{"only": "y"}})
	require.NoError(t, err)
	got, err = nodeB.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1, IncludeVector: true, IncludeMetadata: true})
	require.NoError(t, err)
	require.Equal(t, map[string]interface{}{"only": "y"}, got.Metadata)

	_, err = nodeB.UpdateMetadata(ctx, &UpdateVectorMetadataRequest{Namespace: "docs", ID: 9, Metadata: map[string]interface{}{"a": "b"}})
	require.Error(t, err, "an update of a missing vector is refused")
}

// TestVectorHome_ConcurrentNamespacePatchesAcrossReplicasAllSurvive proves
// two services sharing one home that patch disjoint namespace metadata keys
// at once both keep their key: each CAS attempt merges the patch against
// the record it guards, not against a copy read before the write.
func TestVectorHome_ConcurrentNamespacePatchesAcrossReplicasAllSurvive(t *testing.T) {
	home := sharedHome{kv: kvstoretest.NewGuardedMemoryStore()}
	nodeA, _ := newHomedVectorService(t, home)
	nodeB, _ := newHomedVectorService(t, home)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = nodeA.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs", Metadata: map[string]interface{}{"base": "0"}})
	require.NoError(t, err)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		node := nodeA
		if i%2 == 1 {
			node = nodeB
		}
		wg.Add(1)
		go func(node VectorService, key string) {
			defer wg.Done()
			_, err := node.UpdateNamespace(ctx, &UpdateNamespaceRequest{Namespace: "docs", Metadata: map[string]interface{}{key: "1"}})
			assert.NoError(t, err)
		}(node, fmt.Sprintf("k%d", i))
	}
	wg.Wait()

	got, err := nodeB.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.Len(t, got.Metadata, 17, "base and k0..k15: %v", got.Metadata)
	require.Equal(t, "0", got.Metadata["base"])
	for i := 0; i < 16; i++ {
		require.Equal(t, "1", got.Metadata[fmt.Sprintf("k%d", i)])
	}
}

// TestVectorHome_UpsertRacingRecreateIsRefused is the Codex P1 at
// storage/vector/kv.go:228: node B validates a 2-dimension namespace,
// node A deletes and re-creates it with 3 dimensions before B commits, and
// B's 2-dimension vector must not land in the new namespace.
func TestVectorHome_UpsertRacingRecreateIsRefused(t *testing.T) {
	mem := kvstoretest.NewGuardedMemoryStore()
	hook := &vectorReadHookKV{GuardedMemoryStore: mem}
	nodeA, _ := newHomedVectorService(t, sharedHome{kv: mem})
	nodeB, _ := newHomedVectorService(t, sharedHome{kv: hook})
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	hook.onVectorRead = func() {
		_, err := nodeA.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
		require.NoError(t, err)
		_, err = nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 3, DistanceMetric: "cosine"})
		require.NoError(t, err)
	}
	_, err = nodeB.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1}})
	var mismatch *DimensionMismatchError
	require.ErrorAs(t, err, &mismatch, "the write validated the old incarnation")
	require.Nil(t, hook.onVectorRead, "the recreate ran between validation and commit")

	_, err = nodeA.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: 1, IncludeVector: true, IncludeMetadata: true})
	require.Error(t, err, "the recreated namespace holds no vector of the old dimension")
	_, err = nodeB.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{0, 1, 2}})
	require.NoError(t, err, "a write validated against the new incarnation lands")
}

// TestVectorHome_BatchUpsertRacingRecreateIsRefused is the Codex P1 at
// kv.go:452: a batch validated against one incarnation of a home-backed
// namespace must not land in a namespace recreated with another dimension
// between that validation and the commit.
func TestVectorHome_BatchUpsertRacingRecreateIsRefused(t *testing.T) {
	mem := kvstoretest.NewGuardedMemoryStore()
	hook := &vectorReadHookKV{GuardedMemoryStore: mem}
	nodeA, _ := newHomedVectorService(t, sharedHome{kv: mem})
	nodeB, _ := newHomedVectorService(t, sharedHome{kv: hook})
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	hook.onVectorRead = func() {
		_, err := nodeA.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
		require.NoError(t, err)
		_, err = nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 3, DistanceMetric: "cosine"})
		require.NoError(t, err)
	}
	_, err = nodeB.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{0, 1}},
		{ID: 2, Vector: []float32{1, 0}},
	}})
	var mismatch *DimensionMismatchError
	require.ErrorAs(t, err, &mismatch, "the batch validated the old incarnation")
	require.Nil(t, hook.onVectorRead, "the recreate ran between validation and commit")

	for _, id := range []uint64{1, 2} {
		_, err = nodeA.GetVector(ctx, &GetVectorRequest{Namespace: "docs", ID: id, IncludeVector: true})
		require.Error(t, err, "the recreated namespace holds no vector of the old dimension")
	}
	_, err = nodeB.BatchUpsert(ctx, &BatchUpsertRequest{Namespace: "docs", Vectors: []*VectorData{
		{ID: 1, Vector: []float32{0, 1, 2}},
	}})
	require.NoError(t, err, "a batch validated against the new incarnation lands")
}

func TestVectorService_PrefixTenantStaysNodeWide(t *testing.T) {
	homes := newFakeVectorHomes()
	svc, nodeWide := newHomedVectorService(t, homes)

	exerciseVectorNamespace(t, tenant.WithTenantID(context.Background(), "beta"), svc)
	exerciseVectorNamespace(t, tenant.WithTenantID(context.Background(), tenantid.System), svc)

	nodeNS, err := nodeWide.ListNamespaces(context.Background())
	require.NoError(t, err)
	names := map[string]bool{}
	for _, ns := range nodeNS {
		names[ns.Name] = true
	}
	require.True(t, names[scopedNamespace("beta", "docs")], "beta keeps its prefix-scoped namespace node-wide")
	require.True(t, names[scopedNamespace(tenantid.System, "docs")], "the system tenant stays node-wide")
	require.Nil(t, homes.home("beta"), "a prefix tenant's home is never resolved")
}

func TestKeyspaceReclaim_IsolatedTenantDropLeavesNoHomeVectorKey(t *testing.T) {
	homes := newFakeVectorHomes()
	vecSvc, nodeWide := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	dropped := tenant.ComposeNamespace("acme", "reports")
	kept := tenant.ComposeNamespace("acme", "ledger") + "docs"
	for _, name := range []string{dropped + "docs", dropped + "images", kept} {
		_, err := vecSvc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2, DistanceMetric: "cosine"})
		require.NoError(t, err)
		_, err = vecSvc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: name, ID: 1, Vector: []float32{1, 0}})
		require.NoError(t, err)
	}
	svc := NewKeyspaceReclaimService(ReclaimTarget{KV: newMemoryKVSvc(), Vector: vecSvc})

	require.NoError(t, fenceThenReclaim(ctx, svc, "acme", "reports", ""))

	for _, k := range vectorHomeKeys(t, homes.home("acme")) {
		assert.NotContains(t, k, dropped, "the dropped database left vector key %q in the home store", k)
	}
	list, err := vecSvc.ListNamespaces(ctx, &ListNamespacesRequest{})
	require.NoError(t, err)
	require.Len(t, list.Namespaces, 1)
	assert.Equal(t, kept, list.Namespaces[0].Namespace)
	nodeNS, err := nodeWide.ListNamespaces(context.Background())
	require.NoError(t, err)
	assert.Empty(t, nodeNS, "the node-wide store never held the tenant's vectors")
}

// homeSearchIDs searches namespace docs through svc and returns the result
// IDs in ascending order.
func homeSearchIDs(t *testing.T, svc *vectorService, ctx context.Context) []uint64 {
	t.Helper()
	res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 1}, K: 10})
	require.NoError(t, err)
	ids := make([]uint64, 0, len(res.Results))
	for _, r := range res.Results {
		ids = append(ids, r.ID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func upsertHomeIDs(t *testing.T, svc *vectorService, ctx context.Context, ids ...uint64) {
	t.Helper()
	for _, id := range ids {
		_, err := svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: id, Vector: []float32{float32(id), 1}})
		require.NoError(t, err)
	}
}

// TestVectorService_ReplicaSeesRecreatedHomeNamespace runs two services --
// two replicas -- over one tenant home store. Replica B caches its index of
// docs; replica A then deletes docs, recreates it and fills it with other
// IDs. B must search the new incarnation, not its cached index, whether the
// recreated namespace's generation count equals the cached one or is lower.
func TestVectorService_ReplicaSeesRecreatedHomeNamespace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before []uint64
		after  []uint64
	}{
		{name: "equal generation", before: []uint64{1, 2}, after: []uint64{10, 11}},
		{name: "lower generation", before: []uint64{1, 2, 3}, after: []uint64{10}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			homes := &routedHomes{inHome: true, store: kvstoretest.NewGuardedMemoryStore()}
			_, a := newRoutedStorage(t, homes)
			_, b := newRoutedStorage(t, homes)
			ctx := tenant.WithTenantID(context.Background(), "acme")

			_, err := a.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2})
			require.NoError(t, err)
			upsertHomeIDs(t, a, ctx, tc.before...)
			require.Equal(t, tc.before, homeSearchIDs(t, b, ctx), "replica B indexes the first incarnation")

			_, err = a.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
			require.NoError(t, err)
			_, err = a.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2})
			require.NoError(t, err)
			upsertHomeIDs(t, a, ctx, tc.after...)

			require.Equal(t, tc.after, homeSearchIDs(t, b, ctx),
				"replica B searches the recreated namespace, not its cached index of the deleted one")
			require.Equal(t, tc.after, homeSearchIDs(t, a, ctx))
		})
	}
}

var errHomeRead = errors.New("home store read failed")

// failingHome is a guarded home store that fails, while armed, only the Get
// of a key or the Scan of a prefix containing the named segment; every other
// call, and every call while disarmed, is the real store's.
type failingHome struct {
	*kvstoretest.GuardedMemoryStore
	mu       sync.Mutex
	failGet  string
	failScan string
}

func (f *failingHome) arm(get, scan string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failGet, f.failScan = get, scan
}

func (f *failingHome) Get(ctx context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	fail := f.failGet != "" && strings.Contains(key, f.failGet)
	f.mu.Unlock()
	if fail {
		return nil, errHomeRead
	}
	return f.GuardedMemoryStore.Get(ctx, key)
}

func (f *failingHome) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	f.mu.Lock()
	fail := f.failScan != "" && strings.Contains(prefix, f.failScan)
	f.mu.Unlock()
	if fail {
		return errHomeRead
	}
	return f.GuardedMemoryStore.Scan(ctx, prefix, fn)
}

func requireHomeReadError(t *testing.T, svc *vectorService, ctx context.Context) {
	t.Helper()
	res, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 1}, K: 10})
	require.Nil(t, res, "a failed home read is not an empty result")
	homeErr, ok := errors.AsType[*TenantVectorHomeError](err)
	require.True(t, ok, "got %v", err)
	require.Equal(t, "acme", homeErr.TenantID)
	require.ErrorIs(t, err, errHomeRead)
}

// TestVectorService_HomeReadFailureFailsTheSearch: a search whose home store
// read fails after the home resolved -- the generation read, cold or over a
// cached index, or the vector scan of a rebuild -- returns the tenant's
// TenantVectorHomeError instead of an empty result, and the same search
// answers once the store reads again.
func TestVectorService_HomeReadFailureFailsTheSearch(t *testing.T) {
	for _, tc := range []struct {
		name      string
		warm      bool
		get, scan string
	}{
		{name: "generation read, cold", get: "/gen/"},
		{name: "generation read, cached index", warm: true, get: "/gen/"},
		{name: "vector scan during rebuild", scan: "/v/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &failingHome{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			homes := &routedHomes{inHome: true, store: store}
			_, svc := newRoutedStorage(t, homes)
			ctx := tenant.WithTenantID(context.Background(), "acme")
			_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2})
			require.NoError(t, err)
			upsertHomeIDs(t, svc, ctx, 1, 2)
			if tc.warm {
				require.Equal(t, []uint64{1, 2}, homeSearchIDs(t, svc, ctx))
			} else {
				_, svc = newRoutedStorage(t, homes)
			}

			store.arm(tc.get, tc.scan)
			requireHomeReadError(t, svc, ctx)

			store.arm("", "")
			require.Equal(t, []uint64{1, 2}, homeSearchIDs(t, svc, ctx), "the healthy home answers")
		})
	}
}

// TestVectorHome_DeleteRacingRebuildKeepsReinsertedVector pauses node A's
// delete between its storage write and its index step. While it is paused,
// node B re-inserts the id and node A rebuilds its cached index from the
// home (which holds the re-inserted vector). The late index step must not
// remove the re-inserted vector from A's index: A's next search still finds
// it.
func TestVectorHome_DeleteRacingRebuildKeepsReinsertedVector(t *testing.T) {
	homes := newFakeVectorHomes()
	nodeA, _ := newHomedVectorService(t, homes)
	nodeB, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine"})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 2, Vector: []float32{0, 1}})
	require.NoError(t, err)

	search := &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1}
	res, err := nodeA.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(1), res.Results[0].ID)

	paused := make(chan struct{})
	release := make(chan struct{})
	first := true
	nodeA.(*vectorService).homeWriteHook = func(string) {
		if !first {
			return
		}
		first = false
		close(paused)
		<-release
	}

	deleted := make(chan error, 1)
	go func() {
		_, derr := nodeA.DeleteVector(ctx, &DeleteVectorRequest{Namespace: "docs", ID: 1})
		deleted <- derr
	}()
	<-paused

	_, err = nodeB.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}})
	require.NoError(t, err)
	res, err = nodeA.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(1), res.Results[0].ID, "node A's rebuild sees node B's re-insert")

	close(release)
	require.NoError(t, <-deleted)

	res, err = nodeA.SearchSimilar(ctx, search)
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(1), res.Results[0].ID, "the late delete step must not drop the re-inserted vector from node A's index")
}

// TestVectorHome_UpsertRacingRebuildAndRemoteWriteKeepsRemoteVector: node A
// commits an upsert at generation n+1 and pauses before settling its cached
// index; a search on A rebuilds at n+1; node B commits another ID at n+2.
// A's late step must settle at the generation its own write committed
// (n+1), which the rebuilt index already holds, never at n+2 read later:
// marking the index n+2 would hide B's vector from every later search.
func TestVectorHome_UpsertRacingRebuildAndRemoteWriteKeepsRemoteVector(t *testing.T) {
	homes := newFakeVectorHomes()
	nodeA, _ := newHomedVectorService(t, homes)
	nodeB, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeA.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine", IndexType: "FLAT"})
	require.NoError(t, err)
	_, err = nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 1, Vector: []float32{1, 0}})
	require.NoError(t, err)
	_, err = nodeA.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{1, 0}, K: 1})
	require.NoError(t, err)

	paused := make(chan struct{})
	release := make(chan struct{})
	first := true
	nodeA.(*vectorService).homeWriteHook = func(string) {
		if !first {
			return
		}
		first = false
		close(paused)
		<-release
	}

	upserted := make(chan error, 1)
	go func() {
		_, uerr := nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 2, Vector: []float32{0, 1}})
		upserted <- uerr
	}()
	<-paused

	_, err = nodeA.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{0, 1}, K: 1})
	require.NoError(t, err)
	_, err = nodeB.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 3, Vector: []float32{-1, 0}})
	require.NoError(t, err)

	close(release)
	require.NoError(t, <-upserted)

	res, err := nodeA.SearchSimilar(ctx, &SearchSimilarRequest{Namespace: "docs", QueryVector: []float32{-1, 0}, K: 1})
	require.NoError(t, err)
	require.Len(t, res.Results, 1)
	require.Equal(t, uint64(3), res.Results[0].ID, "node A's late upsert step must not hide node B's vector from its index")
}

// commitPauseHomes resolves every tenant through fakeVectorHomes but hands
// out a store whose first guarded commit pauses until released: the window
// in which another node sharing the home store writes the same ID.
type commitPauseHomes struct {
	*fakeVectorHomes
	paused  chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *commitPauseHomes) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	kv, err := h.fakeVectorHomes.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return &commitPauseKV{GuardedMemoryStore: kv.(*kvstoretest.GuardedMemoryStore), h: h}, nil
}

type commitPauseKV struct {
	*kvstoretest.GuardedMemoryStore
	h *commitPauseHomes
}

func (k *commitPauseKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if k.h.release != nil {
		k.h.once.Do(func() {
			close(k.h.paused)
			<-k.h.release
		})
	}
	return k.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestUpsertVector_HomeReplicasReportCreatedOnce: node A has read ID 9 as
// missing and pauses before its guarded commit; node B, sharing the home
// store, creates 9. A's commit then lands on a stored vector, so A must
// report a replace: of two replicas' upserts of one new ID exactly one
// reports Created.
func TestUpsertVector_HomeReplicasReportCreatedOnce(t *testing.T) {
	shared := newFakeVectorHomes()
	homesA := &commitPauseHomes{fakeVectorHomes: shared}
	nodeA, _ := newHomedVectorService(t, homesA)
	nodeB, _ := newHomedVectorService(t, shared)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeB.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine", IndexType: "FLAT"})
	require.NoError(t, err)

	homesA.paused = make(chan struct{})
	homesA.release = make(chan struct{})
	type result struct {
		res *UpsertVectorResponse
		err error
	}
	done := make(chan result, 1)
	go func() {
		res, uerr := nodeA.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 9, Vector: []float32{1, 0}})
		done <- result{res, uerr}
	}()
	<-homesA.paused

	resB, err := nodeB.UpsertVector(ctx, &UpsertVectorRequest{Namespace: "docs", ID: 9, Vector: []float32{0, 1}})
	require.NoError(t, err)
	require.True(t, resB.Created, "node B's upsert of the missing ID creates it")

	close(homesA.release)
	a := <-done
	require.NoError(t, a.err)
	require.False(t, a.res.Created, "node A's upsert commits over node B's vector and must report a replace")
}

// TestUpdateNamespace_HomeReplicaRecreatedAtOtherDimensionIsRefused: node A
// checks a dimension-2 update against the dimension-2 namespace and pauses
// before its guarded commit; node B, sharing the home store, deletes the
// namespace and re-creates it at dimension 3. A's update must be refused
// with a dimension mismatch, not patch the replacement.
func TestUpdateNamespace_HomeReplicaRecreatedAtOtherDimensionIsRefused(t *testing.T) {
	shared := newFakeVectorHomes()
	homesA := &commitPauseHomes{fakeVectorHomes: shared}
	nodeA, _ := newHomedVectorService(t, homesA)
	nodeB, _ := newHomedVectorService(t, shared)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := nodeB.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 2, DistanceMetric: "cosine", IndexType: "FLAT"})
	require.NoError(t, err)

	homesA.paused = make(chan struct{})
	homesA.release = make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, uerr := nodeA.UpdateNamespace(ctx, &UpdateNamespaceRequest{
			Namespace: "docs",
			Dimension: 2,
			Metadata:  map[string]interface{}{"owner": "a"},
		})
		done <- uerr
	}()
	<-homesA.paused

	_, err = nodeB.DeleteNamespace(ctx, &DeleteNamespaceRequest{Namespace: "docs"})
	require.NoError(t, err)
	_, err = nodeB.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: "docs", Dimension: 3, DistanceMetric: "cosine", IndexType: "FLAT"})
	require.NoError(t, err)

	close(homesA.release)
	uerr := <-done
	var mismatch *DimensionMismatchError
	require.ErrorAs(t, uerr, &mismatch, "the dimension-2 update must not patch the dimension-3 replacement")
	require.Equal(t, 3, mismatch.Expected)
	require.Equal(t, 2, mismatch.Actual)

	info, err := nodeB.GetNamespaceInfo(ctx, &GetNamespaceInfoRequest{Namespace: "docs"})
	require.NoError(t, err)
	require.NotContains(t, info.Metadata, "owner", "the refused update left the replacement untouched")
}

// failDeleteHomes resolves every tenant through fakeVectorHomes but fails
// the home store's single-key deletes while failing is set, as a sweep that
// times out part-way does.
type failDeleteHomes struct {
	*fakeVectorHomes
	failing atomic.Bool
}

func (h *failDeleteHomes) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	kv, err := h.fakeVectorHomes.Resolve(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return &failDeleteKV{GuardedMemoryStore: kv.(*kvstoretest.GuardedMemoryStore), h: h}, nil
}

type failDeleteKV struct {
	*kvstoretest.GuardedMemoryStore
	h *failDeleteHomes
}

func (k *failDeleteKV) Delete(ctx context.Context, key string) error {
	if k.h.failing.Load() {
		return context.DeadlineExceeded
	}
	return k.GuardedMemoryStore.Delete(ctx, key)
}

// TestReclaimVectorNamespaces_RetriedDropFinishesAFailedHomeSweep: a DROP
// retires a home-backed namespace but its vector sweep fails, so the
// namespace leaves the registry with its vectors still stored. The
// reclaimer's retry must finish the sweep: ListNamespaces no longer lists
// the namespace, and a retry that only walked the listing would succeed
// with the embeddings and the retired record left in the tenant home.
func TestReclaimVectorNamespaces_RetriedDropFinishesAFailedHomeSweep(t *testing.T) {
	shared := newFakeVectorHomes()
	homes := &failDeleteHomes{fakeVectorHomes: shared}
	svc, _ := newHomedVectorService(t, homes)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	dbNS := tenant.ComposeNamespace("acme", "reports")
	name := dbNS + "docs"

	_, err := svc.CreateNamespace(ctx, &CreateNamespaceRequest{Namespace: name, Dimension: 2, DistanceMetric: "cosine", IndexType: "FLAT"})
	require.NoError(t, err)
	for id := uint64(1); id <= 3; id++ {
		_, err = svc.UpsertVector(ctx, &UpsertVectorRequest{Namespace: name, ID: id, Vector: []float32{1, float32(id)}})
		require.NoError(t, err)
	}
	home := shared.home("acme")
	before, err := home.List(ctx, "")
	require.NoError(t, err)
	require.NotEmpty(t, before)

	homes.failing.Store(true)
	err = reclaimVectorNamespaces(ctx, svc, dbNS, nil)
	require.Error(t, err, "the first drop's sweep fails part-way")
	homes.failing.Store(false)

	listed, err := svc.ListNamespaces(ctx, &ListNamespacesRequest{})
	require.NoError(t, err)
	require.Empty(t, listed.Namespaces, "the retired namespace is no longer listed")

	require.NoError(t, reclaimVectorNamespaces(ctx, svc, dbNS, nil), "the retried drop")
	left, err := home.List(ctx, "")
	require.NoError(t, err)
	require.Empty(t, left, "the retried drop leaves no vector, record or retired marker in the home")
}
