//go:build qrdb_vector

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

// Package service provides adapters that satisfy the narrow interfaces defined
// in pkg/rag so that service-layer types can be passed to the RAG pipeline
// without creating an import cycle.
package service

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/rag"
)

// KVServicer satisfies rag.KVStore directly because its Put, Get, Delete, and
// Scan method signatures are identical to those of rag.KVStore. No adapter is
// required; pass a KVServicer value wherever a rag.KVStore is needed.
var _ rag.KVStore = (KVServicer)(nil)

// ---------------------------------------------------------------------------
// EmbedProviderAdapter
// ---------------------------------------------------------------------------

// EmbedProviderAdapter wraps EmbeddingServicer so it satisfies rag.EmbedProvider.
type EmbedProviderAdapter struct {
	svc EmbeddingServicer
}

// NewEmbedProviderAdapter wraps svc as a rag.EmbedProvider.
func NewEmbedProviderAdapter(svc EmbeddingServicer) *EmbedProviderAdapter {
	return &EmbedProviderAdapter{svc: svc}
}

// Compile-time assertion.
var _ rag.EmbedProvider = (*EmbedProviderAdapter)(nil)

// Embed implements rag.EmbedProvider by delegating to the underlying service.
func (a *EmbedProviderAdapter) Embed(ctx context.Context, req *rag.EmbedRequest) (*rag.EmbedResponse, error) {
	resp, err := a.svc.Embed(ctx, &EmbedRequest{
		Texts:    req.Texts,
		Model:    req.Model,
		Provider: req.Provider,
	})
	if err != nil {
		return nil, err
	}
	return &rag.EmbedResponse{Embeddings: resp.Embeddings}, nil
}

// BatchEmbed implements rag.EmbedProvider by delegating to the underlying service.
func (a *EmbedProviderAdapter) BatchEmbed(ctx context.Context, req *rag.BatchEmbedRequest) (*rag.BatchEmbedResponse, error) {
	resp, err := a.svc.BatchEmbed(ctx, &BatchEmbedRequest{
		Texts:    req.Texts,
		Model:    req.Model,
		Provider: req.Provider,
	})
	if err != nil {
		return nil, err
	}
	return &rag.BatchEmbedResponse{Embeddings: resp.Embeddings}, nil
}

// ---------------------------------------------------------------------------
// VectorStoreAdapter
// ---------------------------------------------------------------------------

// VectorStoreAdapter wraps a VectorService so it satisfies rag.VectorStore.
// Each call obtains the service from resolve.
type VectorStoreAdapter struct {
	resolve func(ctx context.Context) (context.Context, VectorService, error)
}

// NewVectorStoreAdapter wraps one fixed svc as a rag.VectorStore.
func NewVectorStoreAdapter(svc VectorService) *VectorStoreAdapter {
	return &VectorStoreAdapter{resolve: func(ctx context.Context) (context.Context, VectorService, error) { return ctx, svc, nil }}
}

// NewScopedVectorStoreAdapter returns the RAG pipeline's vector store: every
// call resolves the vector service for the caller's (tenant, database)
// through binding, so vectors are confined to the caller's database and the
// database's seal, ownership and isolation apply (see RAGBinding).
func NewScopedVectorStoreAdapter(binding *RAGBinding) *VectorStoreAdapter {
	return &VectorStoreAdapter{resolve: binding.tenantVector}
}

// Compile-time assertion.
var _ rag.VectorStore = (*VectorStoreAdapter)(nil)

// UpsertVector implements rag.VectorStore by delegating to the underlying service.
func (a *VectorStoreAdapter) UpsertVector(ctx context.Context, req *rag.UpsertVecRequest) (*rag.UpsertVecResponse, error) {
	ctx, svc, err := a.resolve(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := svc.UpsertVector(ctx, &UpsertVectorRequest{
		Namespace: req.Namespace,
		ID:        req.ID,
		Vector:    req.Vector,
		Metadata:  req.Metadata,
	})
	if err != nil {
		return nil, err
	}
	return &rag.UpsertVecResponse{Success: resp.Success}, nil
}

// EnsureNamespace implements rag.VectorStore by creating the namespace when it
// does not yet exist. An AlreadyExists error from the underlying service is
// treated as a success (idempotent). The context carries the tenant ID so the
// scoped namespace is created under the correct tenant automatically.
func (a *VectorStoreAdapter) EnsureNamespace(ctx context.Context, name string, dimension int, metric string) error {
	if metric == "" {
		metric = "cosine"
	}
	ctx, svc, err := a.resolve(ctx)
	if err != nil {
		return err
	}
	_, err = svc.CreateNamespace(ctx, &CreateNamespaceRequest{
		Namespace:      name,
		Dimension:      uint32(dimension), //nolint:gosec // G115: dimension is a small positive int from embedding output
		DistanceMetric: metric,
		IndexType:      "HNSW",
	})
	if err == nil {
		return nil
	}
	// AlreadyExists is not an error — namespace was created by a previous call.
	var exists *NamespaceExistsError
	if errors.As(err, &exists) {
		return nil
	}
	return err
}

// DeleteVector implements rag.VectorStore by removing the vector through the
// underlying service. A vector that is already gone is not an error, so the
// pipeline can retry a removal it did not finish.
func (a *VectorStoreAdapter) DeleteVector(ctx context.Context, namespace string, id uint64) error {
	ctx, svc, err := a.resolve(ctx)
	if err != nil {
		return err
	}
	_, err = svc.DeleteVector(ctx, &DeleteVectorRequest{Namespace: namespace, ID: id})
	if notFound := (*VectorNotFoundError)(nil); errors.As(err, &notFound) {
		return nil
	}
	return err
}

// SearchSimilar implements rag.VectorStore by delegating to the underlying service.
func (a *VectorStoreAdapter) SearchSimilar(ctx context.Context, req *rag.SearchVecRequest) (*rag.SearchVecResponse, error) {
	ctx, svc, err := a.resolve(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := svc.SearchSimilar(ctx, &SearchSimilarRequest{
		Namespace:       req.Namespace,
		QueryVector:     req.QueryVector,
		K:               req.K,
		IncludeMetadata: req.IncludeMetadata,
		MetadataFilter:  req.MetadataFilter,
	})
	if err != nil {
		return nil, err
	}

	results := make([]*rag.VecSearchResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = &rag.VecSearchResult{
			ID:       r.ID,
			Distance: r.Distance,
			Metadata: r.Metadata,
		}
	}
	return &rag.SearchVecResponse{Results: results}, nil
}
