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

package server

import (
	"context"
	"strconv"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

const defaultTenantHomesMaxOpen = qrdbconfig.DefaultTenantHomesMaxOpen

// VectorStoreOpenError is returned when a tenant's vector store or the
// service over it fails to open.
type VectorStoreOpenError struct {
	// TenantID is the tenant whose store failed to open.
	TenantID string
	Err      error
}

// Error implements the error interface.
func (e *VectorStoreOpenError) Error() string {
	return "server: open vector store of tenant " + strconv.Quote(e.TenantID) + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *VectorStoreOpenError) Unwrap() error { return e.Err }

// tenantVectorService is one tenant's VectorService through TenantVectors:
// each call opens the tenant's store if it is closed and holds it open until
// the call returns.
type tenantVectorService struct {
	v        *TenantVectors
	tenantID string
}

var _ service.VectorService = (*tenantVectorService)(nil)

// callVector runs f on the tenant's open service, holding the store open.
func callVector[Req, Resp any](ctx context.Context, w *tenantVectorService, req *Req,
	f func(service.VectorService, context.Context, *Req) (*Resp, error)) (*Resp, error) {
	svc, release, err := w.v.acquire(ctx, w.tenantID)
	if err != nil {
		return nil, err
	}
	defer release()
	return f(svc, ctx, req)
}

// CreateNamespace implements service.VectorService.
func (w *tenantVectorService) CreateNamespace(ctx context.Context, req *service.CreateNamespaceRequest) (*service.CreateNamespaceResponse, error) {
	return callVector(ctx, w, req, service.VectorService.CreateNamespace)
}

// UpdateNamespace implements service.VectorService.
func (w *tenantVectorService) UpdateNamespace(ctx context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
	return callVector(ctx, w, req, service.VectorService.UpdateNamespace)
}

// DeleteNamespace implements service.VectorService.
func (w *tenantVectorService) DeleteNamespace(ctx context.Context, req *service.DeleteNamespaceRequest) (*service.DeleteNamespaceResponse, error) {
	return callVector(ctx, w, req, service.VectorService.DeleteNamespace)
}

// ListNamespaces implements service.VectorService.
func (w *tenantVectorService) ListNamespaces(ctx context.Context, req *service.ListNamespacesRequest) (*service.ListNamespacesResponse, error) {
	return callVector(ctx, w, req, service.VectorService.ListNamespaces)
}

// GetNamespaceInfo implements service.VectorService.
func (w *tenantVectorService) GetNamespaceInfo(ctx context.Context, req *service.GetNamespaceInfoRequest) (*service.GetNamespaceInfoResponse, error) {
	return callVector(ctx, w, req, service.VectorService.GetNamespaceInfo)
}

// UpsertVector implements service.VectorService.
func (w *tenantVectorService) UpsertVector(ctx context.Context, req *service.UpsertVectorRequest) (*service.UpsertVectorResponse, error) {
	return callVector(ctx, w, req, service.VectorService.UpsertVector)
}

// GetVector implements service.VectorService.
func (w *tenantVectorService) GetVector(ctx context.Context, req *service.GetVectorRequest) (*service.GetVectorResponse, error) {
	return callVector(ctx, w, req, service.VectorService.GetVector)
}

// DeleteVector implements service.VectorService.
func (w *tenantVectorService) DeleteVector(ctx context.Context, req *service.DeleteVectorRequest) (*service.DeleteVectorResponse, error) {
	return callVector(ctx, w, req, service.VectorService.DeleteVector)
}

// BatchUpsert implements service.VectorService.
func (w *tenantVectorService) BatchUpsert(ctx context.Context, req *service.BatchUpsertRequest) (*service.BatchUpsertResponse, error) {
	return callVector(ctx, w, req, service.VectorService.BatchUpsert)
}

// BatchDeleteVectors implements service.VectorService.
func (w *tenantVectorService) BatchDeleteVectors(ctx context.Context, req *service.BatchDeleteVectorsRequest) (*service.BatchDeleteVectorsResponse, error) {
	return callVector(ctx, w, req, service.VectorService.BatchDeleteVectors)
}

// ListVectors implements service.VectorService.
func (w *tenantVectorService) ListVectors(ctx context.Context, req *service.ListVectorsRequest) (*service.ListVectorsResponse, error) {
	return callVector(ctx, w, req, service.VectorService.ListVectors)
}

// UpdateMetadata implements service.VectorService.
func (w *tenantVectorService) UpdateMetadata(ctx context.Context, req *service.UpdateVectorMetadataRequest) (*service.UpdateVectorMetadataResponse, error) {
	return callVector(ctx, w, req, service.VectorService.UpdateMetadata)
}

// SearchSimilar implements service.VectorService.
func (w *tenantVectorService) SearchSimilar(ctx context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
	return callVector(ctx, w, req, service.VectorService.SearchSimilar)
}

// SearchByMetadata implements service.VectorService.
func (w *tenantVectorService) SearchByMetadata(ctx context.Context, req *service.SearchByMetadataRequest) (*service.SearchByMetadataResponse, error) {
	return callVector(ctx, w, req, service.VectorService.SearchByMetadata)
}

// HybridSearch implements service.VectorService.
func (w *tenantVectorService) HybridSearch(ctx context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
	return callVector(ctx, w, req, service.VectorService.HybridSearch)
}

// SearchByID implements service.VectorService.
func (w *tenantVectorService) SearchByID(ctx context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
	return callVector(ctx, w, req, service.VectorService.SearchByID)
}

// RebuildIndex implements service.VectorService.
func (w *tenantVectorService) RebuildIndex(ctx context.Context, req *service.RebuildIndexRequest) (*service.RebuildIndexResponse, error) {
	return callVector(ctx, w, req, service.VectorService.RebuildIndex)
}

// GetRebuildProgress implements service.VectorService.
func (w *tenantVectorService) GetRebuildProgress(ctx context.Context, req *service.GetRebuildProgressRequest) (*service.GetRebuildProgressResponse, error) {
	return callVector(ctx, w, req, service.VectorService.GetRebuildProgress)
}

// GetIndexStats implements service.VectorService.
func (w *tenantVectorService) GetIndexStats(ctx context.Context, req *service.GetIndexStatsRequest) (*service.GetIndexStatsResponse, error) {
	return callVector(ctx, w, req, service.VectorService.GetIndexStats)
}

// CompactNamespace implements service.VectorService.
func (w *tenantVectorService) CompactNamespace(ctx context.Context, req *service.CompactNamespaceRequest) (*service.CompactNamespaceResponse, error) {
	return callVector(ctx, w, req, service.VectorService.CompactNamespace)
}

// GetCompactionProgress implements service.VectorService.
func (w *tenantVectorService) GetCompactionProgress(ctx context.Context, req *service.GetCompactionProgressRequest) (*service.GetCompactionProgressResponse, error) {
	return callVector(ctx, w, req, service.VectorService.GetCompactionProgress)
}
