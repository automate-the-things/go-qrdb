//go:build qrdb_vector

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

package unix

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.RAGClient = (*Transport)(nil)

// ragIngestChunkConfig builds a proto ChunkConfig from the flat request fields,
// returning nil when no chunk overrides are supplied.
func ragIngestChunkConfig(req *transport.RAGIngestRequest) *pb.ChunkConfig {
	if req.ChunkStrategy == "" && req.ChunkSize == 0 && req.ChunkOverlap == 0 && req.ChunkMinSize == 0 {
		return nil
	}
	return &pb.ChunkConfig{
		Strategy:  req.ChunkStrategy,
		ChunkSize: int32(req.ChunkSize),
		Overlap:   int32(req.ChunkOverlap),
		MinSize:   int32(req.ChunkMinSize),
	}
}

// RAGIngestDocument ingests a document via the RAGIngestDocument RPC over
// the Unix domain socket.
func (t *Transport) RAGIngestDocument(ctx context.Context, req *transport.RAGIngestRequest) (*transport.RAGIngestResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.RAGIngestDocument(ctx, &pb.RAGIngestDocumentRequest{
		DocumentId:  req.DocumentID,
		Text:        req.Text,
		Namespace:   req.Namespace,
		Model:       req.Model,
		Provider:    req.Provider,
		ChunkConfig: ragIngestChunkConfig(req),
		Metadata:    req.Metadata,
	})
	if err != nil {
		return nil, mapGRPCError("RAGIngestDocument", err)
	}
	return &transport.RAGIngestResponse{
		DocumentID: resp.GetDocumentId(),
		ChunkCount: int(resp.GetChunkCount()),
		Namespace:  resp.GetNamespace(),
	}, nil
}

// RAGQuery retrieves semantically similar passages via the RAGQuery RPC
// over the Unix domain socket.
func (t *Transport) RAGQuery(ctx context.Context, req *transport.RAGQueryRequest) (*transport.RAGQueryResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.RAGQuery(ctx, &pb.RAGQueryRequest{
		Query:     req.Query,
		Namespace: req.Namespace,
		TopK:      int32(req.TopK),
		Model:     req.Model,
		Provider:  req.Provider,
		Filter:    req.Filter,
	})
	if err != nil {
		return nil, mapGRPCError("RAGQuery", err)
	}
	results := make([]*transport.RAGQueryResult, len(resp.GetResults()))
	for i, r := range resp.GetResults() {
		results[i] = &transport.RAGQueryResult{
			ChunkText:  r.GetChunkText(),
			Score:      r.GetScore(),
			DocumentID: r.GetDocumentId(),
			ChunkIndex: int(r.GetChunkIndex()),
			Metadata:   r.GetMetadata(),
		}
	}
	return &transport.RAGQueryResponse{Results: results}, nil
}

// RAGDeleteDocument removes a document via the RAGDeleteDocument RPC over
// the Unix domain socket.
func (t *Transport) RAGDeleteDocument(ctx context.Context, req *transport.RAGDeleteDocumentRequest) (*transport.RAGDeleteDocumentResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.RAGDeleteDocument(ctx, &pb.RAGDeleteDocumentRequest{
		DocumentId: req.DocumentID,
		Namespace:  req.Namespace,
	})
	if err != nil {
		return nil, mapGRPCError("RAGDeleteDocument", err)
	}
	return &transport.RAGDeleteDocumentResponse{
		DocumentID:    resp.GetDocumentId(),
		ChunksRemoved: int(resp.GetChunksRemoved()),
	}, nil
}

// RAGListDocuments lists ingested documents via the RAGListDocuments RPC
// over the Unix domain socket.
func (t *Transport) RAGListDocuments(ctx context.Context, req *transport.RAGListDocumentsRequest) (*transport.RAGListDocumentsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.RAGListDocuments(ctx, &pb.RAGListDocumentsRequest{
		Namespace: req.Namespace,
		Limit:     int32(req.Limit),
		Offset:    int32(req.Offset),
	})
	if err != nil {
		return nil, mapGRPCError("RAGListDocuments", err)
	}
	docs := make([]*transport.RAGDocumentInfo, len(resp.GetDocuments()))
	for i, d := range resp.GetDocuments() {
		docs[i] = &transport.RAGDocumentInfo{
			ID:         d.GetId(),
			Namespace:  d.GetNamespace(),
			ChunkCount: int(d.GetChunkCount()),
			Metadata:   d.GetMetadata(),
		}
	}
	return &transport.RAGListDocumentsResponse{Documents: docs, Total: int(resp.GetTotal())}, nil
}
