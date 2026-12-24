// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package homevector

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// OpenFunc opens a tenant's vector service for one call. The call runs
// release when it ends.
type OpenFunc func(ctx context.Context) (svc service.VectorServicer, release func(), err error)

// Service is the vector service of a tenant's home as the server holds it:
// it opens the home's store for each call, so a caller may hold it for longer
// than the home stays open. A home that does not open refuses the call.
type Service struct {
	open   OpenFunc
	policy atomic.Pointer[tenant.ClusterIsolationPolicyReader]

	// locks holds each namespace's lock, under mu. They are kept here and not
	// in the open service, so a write and a reclamation exclude each other
	// across a close of the home between them.
	mu    sync.Mutex
	locks map[string]*sync.RWMutex
}

// Compile-time interface checks.
var (
	_ service.VectorServicer        = (*Service)(nil)
	_ service.VectorNamespaceLocker = (*Service)(nil)
)

// NewService returns the vector service that calls what open returns.
func NewService(open OpenFunc) *Service { return &Service{open: open} }

// lock returns namespace's lock.
func (s *Service) lock(namespace string) *sync.RWMutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.locks[namespace]
	if !ok {
		if s.locks == nil {
			s.locks = make(map[string]*sync.RWMutex)
		}
		l = &sync.RWMutex{}
		s.locks[namespace] = l
	}
	return l
}

// LockVectorNamespaceWrite implements service.VectorNamespaceLocker.
func (s *Service) LockVectorNamespaceWrite(namespace string) (unlock func()) {
	l := s.lock(namespace)
	l.RLock()
	return l.RUnlock
}

// LockVectorNamespaceReclaim implements service.VectorNamespaceLocker.
func (s *Service) LockVectorNamespaceReclaim(namespace string) (unlock func()) {
	l := s.lock(namespace)
	l.Lock()
	return l.Unlock
}

// SetClusterIsolationPolicyReader sets the reader of the cluster's isolation
// policy that CreateNamespace consults, as the node's own vector service
// does.
func (s *Service) SetClusterIsolationPolicyReader(r tenant.ClusterIsolationPolicyReader) {
	s.policy.Store(&r)
}

// call runs method on the service open returns, with req.
func call[Req, Resp any](ctx context.Context, s *Service, req Req, method func(service.VectorServicer, context.Context, Req) (Resp, error)) (Resp, error) {
	svc, release, err := s.open(ctx)
	if err != nil {
		var zero Resp
		return zero, err
	}
	defer release()
	return method(svc, ctx, req)
}

// CreateNamespace implements service.VectorServicer.
func (s *Service) CreateNamespace(ctx context.Context, req *service.CreateNamespaceRequest) (*service.CreateNamespaceResponse, error) {
	return call(ctx, s, req, func(svc service.VectorServicer, ctx context.Context, req *service.CreateNamespaceRequest) (*service.CreateNamespaceResponse, error) {
		if r := s.policy.Load(); r != nil {
			if p, ok := svc.(interface {
				SetClusterIsolationPolicyReader(tenant.ClusterIsolationPolicyReader)
			}); ok {
				p.SetClusterIsolationPolicyReader(*r)
			}
		}
		return svc.CreateNamespace(ctx, req)
	})
}

// UpdateNamespace implements service.VectorServicer.
func (s *Service) UpdateNamespace(ctx context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
	return call(ctx, s, req, service.VectorServicer.UpdateNamespace)
}

// DeleteNamespace implements service.VectorServicer.
func (s *Service) DeleteNamespace(ctx context.Context, req *service.DeleteNamespaceRequest) (*service.DeleteNamespaceResponse, error) {
	return call(ctx, s, req, service.VectorServicer.DeleteNamespace)
}

// ListNamespaces implements service.VectorServicer.
func (s *Service) ListNamespaces(ctx context.Context, req *service.ListNamespacesRequest) (*service.ListNamespacesResponse, error) {
	return call(ctx, s, req, service.VectorServicer.ListNamespaces)
}

// GetNamespaceInfo implements service.VectorServicer.
func (s *Service) GetNamespaceInfo(ctx context.Context, req *service.GetNamespaceInfoRequest) (*service.GetNamespaceInfoResponse, error) {
	return call(ctx, s, req, service.VectorServicer.GetNamespaceInfo)
}

// UpsertVector implements service.VectorServicer.
func (s *Service) UpsertVector(ctx context.Context, req *service.UpsertVectorRequest) (*service.UpsertVectorResponse, error) {
	return call(ctx, s, req, service.VectorServicer.UpsertVector)
}

// GetVector implements service.VectorServicer.
func (s *Service) GetVector(ctx context.Context, req *service.GetVectorRequest) (*service.GetVectorResponse, error) {
	return call(ctx, s, req, service.VectorServicer.GetVector)
}

// DeleteVector implements service.VectorServicer.
func (s *Service) DeleteVector(ctx context.Context, req *service.DeleteVectorRequest) (*service.DeleteVectorResponse, error) {
	return call(ctx, s, req, service.VectorServicer.DeleteVector)
}

// BatchUpsert implements service.VectorServicer.
func (s *Service) BatchUpsert(ctx context.Context, req *service.BatchUpsertRequest) (*service.BatchUpsertResponse, error) {
	return call(ctx, s, req, service.VectorServicer.BatchUpsert)
}

// BatchDeleteVectors implements service.VectorServicer.
func (s *Service) BatchDeleteVectors(ctx context.Context, req *service.BatchDeleteVectorsRequest) (*service.BatchDeleteVectorsResponse, error) {
	return call(ctx, s, req, service.VectorServicer.BatchDeleteVectors)
}

// ListVectors implements service.VectorServicer.
func (s *Service) ListVectors(ctx context.Context, req *service.ListVectorsRequest) (*service.ListVectorsResponse, error) {
	return call(ctx, s, req, service.VectorServicer.ListVectors)
}

// UpdateMetadata implements service.VectorServicer.
func (s *Service) UpdateMetadata(ctx context.Context, req *service.UpdateVectorMetadataRequest) (*service.UpdateVectorMetadataResponse, error) {
	return call(ctx, s, req, service.VectorServicer.UpdateMetadata)
}

// SearchSimilar implements service.VectorServicer.
func (s *Service) SearchSimilar(ctx context.Context, req *service.SearchSimilarRequest) (*service.SearchSimilarResponse, error) {
	return call(ctx, s, req, service.VectorServicer.SearchSimilar)
}

// SearchByMetadata implements service.VectorServicer.
func (s *Service) SearchByMetadata(ctx context.Context, req *service.SearchByMetadataRequest) (*service.SearchByMetadataResponse, error) {
	return call(ctx, s, req, service.VectorServicer.SearchByMetadata)
}

// HybridSearch implements service.VectorServicer.
func (s *Service) HybridSearch(ctx context.Context, req *service.HybridSearchRequest) (*service.HybridSearchResponse, error) {
	return call(ctx, s, req, service.VectorServicer.HybridSearch)
}

// SearchByID implements service.VectorServicer.
func (s *Service) SearchByID(ctx context.Context, req *service.SearchByIDRequest) (*service.SearchByIDResponse, error) {
	return call(ctx, s, req, service.VectorServicer.SearchByID)
}

// RebuildIndex implements service.VectorServicer.
func (s *Service) RebuildIndex(ctx context.Context, req *service.RebuildIndexRequest) (*service.RebuildIndexResponse, error) {
	return call(ctx, s, req, service.VectorServicer.RebuildIndex)
}

// GetRebuildProgress implements service.VectorServicer.
func (s *Service) GetRebuildProgress(ctx context.Context, req *service.GetRebuildProgressRequest) (*service.GetRebuildProgressResponse, error) {
	return call(ctx, s, req, service.VectorServicer.GetRebuildProgress)
}

// GetIndexStats implements service.VectorServicer.
func (s *Service) GetIndexStats(ctx context.Context, req *service.GetIndexStatsRequest) (*service.GetIndexStatsResponse, error) {
	return call(ctx, s, req, service.VectorServicer.GetIndexStats)
}

// CompactNamespace implements service.VectorServicer.
func (s *Service) CompactNamespace(ctx context.Context, req *service.CompactNamespaceRequest) (*service.CompactNamespaceResponse, error) {
	return call(ctx, s, req, service.VectorServicer.CompactNamespace)
}

// GetCompactionProgress implements service.VectorServicer.
func (s *Service) GetCompactionProgress(ctx context.Context, req *service.GetCompactionProgressRequest) (*service.GetCompactionProgressResponse, error) {
	return call(ctx, s, req, service.VectorServicer.GetCompactionProgress)
}
