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

// Package service provides the RAG (Retrieval-Augmented Generation) service
// layer. RAGServicer sits between the API handlers and the rag package,
// providing a clean abstraction over document ingestion and retrieval.
package service

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/rag"
)

// RAGServicer manages the RAG pipeline: document ingestion, semantic retrieval,
// document deletion, and listing. All methods are safe for concurrent use.
type RAGServicer interface {
	// IngestDocument chunks, embeds, and stores a document in the vector store
	// and KV store for later retrieval.
	IngestDocument(ctx context.Context, req *IngestDocumentRequest) (*IngestDocumentResponse, error)

	// Query embeds the query text and retrieves the most semantically similar
	// passages from the specified namespace.
	Query(ctx context.Context, req *RAGQueryRequest) (*RAGQueryResponse, error)

	// DeleteDocument removes a document and all its chunk vectors and KV
	// entries from the pipeline.
	DeleteDocument(ctx context.Context, req *DeleteRAGDocumentRequest) (*DeleteRAGDocumentResponse, error)

	// ListDocuments returns metadata about ingested documents in a namespace,
	// with optional pagination.
	ListDocuments(ctx context.Context, req *ListRAGDocumentsRequest) (*ListRAGDocumentsResponse, error)

	// Close releases all resources held by the service. Subsequent calls to
	// any method return RAGServiceClosedError.
	Close() error
}

// RAGIngestResult is the result from a RAG document ingestion operation.
type RAGIngestResult struct {
	// DocumentID is the ingested document's identifier.
	DocumentID string

	// ChunkCount is the number of chunks created from the document.
	ChunkCount int

	// Namespace is the vector namespace where embeddings were stored.
	Namespace string
}

// RAGIngestor abstracts the document ingestion pipeline (chunk, embed, store).
// The concrete implementation lives in pkg/rag behind a build tag.
type RAGIngestor interface {
	// Ingest validates the document, chunks it, embeds the chunks, and stores
	// the results. Returns a summary of the ingestion.
	Ingest(ctx context.Context, req *IngestDocumentRequest) (*RAGIngestResult, error)

	// RemoveChunks removes every chunk stored for the document: each chunk's
	// vector and then its text. It leaves the document record, which the
	// caller removes once RemoveChunks succeeds, so a failed removal is
	// retried by calling it again.
	RemoveChunks(ctx context.Context, namespace, documentID string) error
}

// RAGRetrievalResult is a single retrieved passage from the RAG pipeline.
type RAGRetrievalResult struct {
	// ChunkText is the text content of the retrieved chunk.
	ChunkText string

	// Score is the similarity score (lower distance = higher relevance).
	Score float32

	// DocumentID is the source document identifier.
	DocumentID string

	// ChunkIndex is the zero-based ordinal of the chunk within its document.
	ChunkIndex int

	// Metadata contains the chunk's stored metadata.
	Metadata map[string]string
}

// RAGRetrieveResult contains results from a retrieval operation.
type RAGRetrieveResult struct {
	// Results is the list of retrieved passages ordered by relevance.
	Results []*RAGRetrievalResult
}

// RAGRetriever abstracts the retrieval leg of the RAG pipeline (embed query,
// vector search, fetch chunk text). The concrete implementation lives in
// pkg/rag behind a build tag.
type RAGRetriever interface {
	// Retrieve embeds the query, performs a similarity search, and returns
	// ranked results with their chunk text.
	Retrieve(ctx context.Context, req *RAGQueryRequest) (*RAGRetrieveResult, error)
}

// RAGServiceOption is a functional option for NewRAGService.
type RAGServiceOption func(*ragService)

// WithRAGFeatureGates sets the cluster's feature gates. Until
// featuregate.RAGKeyMembers is active the service, its ingestor and its
// retriever keep the documents under the keys of the previous release, so one
// ingested through this member is found through a member that runs it. Without
// the option every member is taken to run this release.
func WithRAGFeatureGates(gates FeatureGatedHost) RAGServiceOption {
	return func(s *ragService) { s.featureGates = gates }
}

// ragDocumentMeta is used for JSON serialization of document metadata stored
// in the KV store. It mirrors the shape of pkg/rag.DocumentInfo but is defined
// locally to avoid importing the build-tag-guarded package.
type ragDocumentMeta struct {
	ID         string            `json:"ID"`
	Namespace  string            `json:"Namespace"`
	ChunkCount int               `json:"ChunkCount"`
	Metadata   map[string]string `json:"Metadata,omitempty"`
}

// ragService is the production implementation of RAGServicer.
type ragService struct {
	ingestor  RAGIngestor
	retriever RAGRetriever
	kvSvc     *ScopedRAGStore
	closed    atomic.Bool

	// featureGates is what WithRAGFeatureGates set, or nil.
	featureGates FeatureGatedHost
}

// Compile-time assertion that ragService implements RAGServicer.
var _ RAGServicer = (*ragService)(nil)

// NewRAGService constructs a RAGServicer backed by the supplied Ingestor,
// Retriever, and store, which it lists and deletes documents through. The
// store is the same ScopedRAGStore the Ingestor and Retriever were built over,
// so every record the service reaches is the caller's (tenant, database).
func NewRAGService(
	ingestor RAGIngestor,
	retriever RAGRetriever,
	kvSvc *ScopedRAGStore,
	opts ...RAGServiceOption,
) RAGServicer {
	s := &ragService{
		ingestor:  ingestor,
		retriever: retriever,
		kvSvc:     kvSvc,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

var _ RAGRegistryBinder = (*ragService)(nil)

// BindRegistry implements RAGRegistryBinder: it binds the registry the
// service's store -- and the ingestor and retriever built over the same
// binding -- resolve every record through.
func (s *ragService) BindRegistry(reg Registry, opts ...RAGBindOption) {
	s.kvSvc.binding.Bind(reg, opts...)
}

// withKeyLayout returns ctx carrying the key layout of one call. It is read
// here, once per call, and the ingestor and the retriever take it from the
// context, so a call the feature activates under stays in one layout. The
// gate is asked for shard 0: the keys are written through whichever group
// holds the database, so every member of the cluster must support them.
func (s *ragService) withKeyLayout(ctx context.Context) (context.Context, ragkey.Layout) {
	layout := ragkey.Members
	if s.featureGates != nil && !s.featureGates.FeatureEnabled(0, featuregate.RAGKeyMembers) {
		layout = ragkey.Colon
	}
	return ragkey.WithLayout(ctx, layout), layout
}

// IngestDocument validates the request, delegates to the Ingestor, and
// returns a summary of the ingestion result.
func (s *ragService) IngestDocument(ctx context.Context, req *IngestDocumentRequest) (*IngestDocumentResponse, error) {
	if s.closed.Load() {
		return nil, &RAGServiceClosedError{}
	}

	ctx, _ = s.withKeyLayout(ctx)
	resp, err := s.ingestor.Ingest(ctx, req)
	if err != nil {
		return nil, &RAGIngestError{Cause: err}
	}

	return &IngestDocumentResponse{
		DocumentID: resp.DocumentID,
		ChunkCount: resp.ChunkCount,
		Namespace:  resp.Namespace,
	}, nil
}

// Query embeds the query and retrieves the most relevant passages from the
// specified namespace.
func (s *ragService) Query(ctx context.Context, req *RAGQueryRequest) (*RAGQueryResponse, error) {
	if s.closed.Load() {
		return nil, &RAGServiceClosedError{}
	}

	ctx, _ = s.withKeyLayout(ctx)
	resp, err := s.retriever.Retrieve(ctx, req)
	if err != nil {
		return nil, &RAGQueryError{Cause: err}
	}

	results := make([]*RAGQueryResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = &RAGQueryResult{
			ChunkText:  r.ChunkText,
			Score:      r.Score,
			DocumentID: r.DocumentID,
			ChunkIndex: r.ChunkIndex,
			Metadata:   r.Metadata,
		}
	}

	return &RAGQueryResponse{Results: results}, nil
}

// DeleteDocument removes a document's metadata, all chunk text entries, and
// all chunk vectors from the pipeline.
func (s *ragService) DeleteDocument(ctx context.Context, req *DeleteRAGDocumentRequest) (*DeleteRAGDocumentResponse, error) {
	if s.closed.Load() {
		return nil, &RAGServiceClosedError{}
	}

	// Look up the document metadata to determine chunk count.
	ctx, _ = s.withKeyLayout(ctx)
	metaKey := rag.DocumentKey(ctx, req.Namespace, req.DocumentID)
	metaBytes, err := s.kvSvc.Get(ctx, metaKey)
	if err != nil {
		if _, missing := errors.AsType[keyNotFoundErr](err); missing {
			return nil, &RAGDocumentNotFoundError{ID: req.DocumentID, Namespace: req.Namespace}
		}
		return nil, &RAGDeleteError{ID: req.DocumentID, Cause: err}
	}

	var docInfo ragDocumentMeta
	if err = json.Unmarshal(metaBytes, &docInfo); err != nil {
		return nil, &RAGDeleteError{ID: req.DocumentID, Cause: err}
	}

	// Remove every chunk's vector and text before the document record:
	// until the record is gone, a retried delete finds the document and the
	// chunks a failed removal left.
	if err = s.ingestor.RemoveChunks(ctx, req.Namespace, req.DocumentID); err != nil {
		return nil, &RAGDeleteError{ID: req.DocumentID, Cause: err}
	}
	if err = s.kvSvc.Delete(ctx, metaKey); err != nil {
		return nil, &RAGDeleteError{ID: req.DocumentID, Cause: err}
	}

	return &DeleteRAGDocumentResponse{
		DocumentID:    req.DocumentID,
		ChunksRemoved: docInfo.ChunkCount,
	}, nil
}

// ragRecordDecodeError reports a stored document record that is not valid.
type ragRecordDecodeError struct {
	documentID string
	cause      error
}

func (e *ragRecordDecodeError) Error() string {
	return fmt.Sprintf("decode the record of document %q: %v", e.documentID, e.cause)
}

func (e *ragRecordDecodeError) Unwrap() error { return e.cause }

// ListDocuments returns metadata about the ingested documents in a namespace
// in document ID order, so pages taken with Limit and Offset do not overlap.
// A document record that cannot be decoded fails the call.
func (s *ragService) ListDocuments(ctx context.Context, req *ListRAGDocumentsRequest) (*ListRAGDocumentsResponse, error) {
	if s.closed.Load() {
		return nil, &RAGServiceClosedError{}
	}

	ctx, keys := s.withKeyLayout(ctx)
	raw, err := s.kvSvc.Scan(ctx, rag.NamespaceKeyPrefix(ctx, req.Namespace))
	if err != nil {
		return nil, &RAGQueryError{Cause: err}
	}

	// The scan also holds the chunk texts.
	docs := make([]*RAGDocumentInfo, 0, len(raw))
	for key, val := range raw {
		docID, ok := keys.RecordDocument(key, req.Namespace)
		if !ok {
			continue
		}
		var info ragDocumentMeta
		if err = json.Unmarshal(val, &info); err != nil {
			return nil, &RAGQueryError{Cause: &ragRecordDecodeError{documentID: docID, cause: err}}
		}
		docs = append(docs, &RAGDocumentInfo{
			ID:         info.ID,
			Namespace:  info.Namespace,
			ChunkCount: info.ChunkCount,
			Metadata:   info.Metadata,
		})
	}

	// The scan is a map, so its order differs from call to call.
	slices.SortFunc(docs, func(a, b *RAGDocumentInfo) int {
		return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.Namespace, b.Namespace))
	})

	total := len(docs)

	// Apply pagination.
	if req.Offset > 0 {
		if req.Offset >= len(docs) {
			docs = docs[:0]
		} else {
			docs = docs[req.Offset:]
		}
	}
	if req.Limit > 0 && len(docs) > req.Limit {
		docs = docs[:req.Limit]
	}

	return &ListRAGDocumentsResponse{
		Documents: docs,
		Total:     total,
	}, nil
}

// Close marks the service as closed. Subsequent calls to any method return
// RAGServiceClosedError. Close is idempotent.
func (s *ragService) Close() error {
	s.closed.CompareAndSwap(false, true)
	return nil
}
