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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// protoToChunkConfig converts a proto ChunkConfig to its service form, or nil
// when the request omits it.
func protoToChunkConfig(c *pb.ChunkConfig) *service.ChunkConfig {
	if c == nil {
		return nil
	}
	return &service.ChunkConfig{
		Strategy:  c.GetStrategy(),
		ChunkSize: int(c.GetChunkSize()),
		Overlap:   int(c.GetOverlap()),
		MinSize:   int(c.GetMinSize()),
	}
}

// handleRAGIngestDocument chunks, embeds, and stores a document.
func (s *Server) handleRAGIngestDocument(ctx context.Context, payload []byte) ([]byte, error) {
	if s.ragSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "rag"}
	}

	var req pb.RAGIngestDocumentRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	resp, err := s.ragSvc.IngestDocument(ctx, &service.IngestDocumentRequest{
		DocumentID:  req.GetDocumentId(),
		Text:        req.GetText(),
		Namespace:   req.GetNamespace(),
		Model:       req.GetModel(),
		Provider:    req.GetProvider(),
		ChunkConfig: protoToChunkConfig(req.GetChunkConfig()),
		Metadata:    req.GetMetadata(),
	})
	if err != nil {
		return nil, err
	}

	out, err := proto.Marshal(&pb.RAGIngestDocumentResponse{
		DocumentId: resp.DocumentID,
		ChunkCount: int32(resp.ChunkCount),
		Namespace:  resp.Namespace,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}

// handleRAGQuery retrieves the most semantically similar passages.
func (s *Server) handleRAGQuery(ctx context.Context, payload []byte) ([]byte, error) {
	if s.ragSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "rag"}
	}

	var req pb.RAGQueryRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	resp, err := s.ragSvc.Query(ctx, &service.RAGQueryRequest{
		Query:     req.GetQuery(),
		Namespace: req.GetNamespace(),
		TopK:      int(req.GetTopK()),
		Model:     req.GetModel(),
		Provider:  req.GetProvider(),
		Filter:    req.GetFilter(),
	})
	if err != nil {
		return nil, err
	}

	results := make([]*pb.RAGQueryResult, len(resp.Results))
	for i, r := range resp.Results {
		results[i] = &pb.RAGQueryResult{
			ChunkText:  r.ChunkText,
			Score:      r.Score,
			DocumentId: r.DocumentID,
			ChunkIndex: int32(r.ChunkIndex),
			Metadata:   r.Metadata,
		}
	}
	out, err := proto.Marshal(&pb.RAGQueryResponse{Results: results})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}

// handleRAGDeleteDocument removes a document and all of its chunk vectors.
func (s *Server) handleRAGDeleteDocument(ctx context.Context, payload []byte) ([]byte, error) {
	if s.ragSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "rag"}
	}

	var req pb.RAGDeleteDocumentRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	resp, err := s.ragSvc.DeleteDocument(ctx, &service.DeleteRAGDocumentRequest{
		DocumentID: req.GetDocumentId(),
		Namespace:  req.GetNamespace(),
	})
	if err != nil {
		return nil, err
	}

	out, err := proto.Marshal(&pb.RAGDeleteDocumentResponse{
		DocumentId:    resp.DocumentID,
		ChunksRemoved: int32(resp.ChunksRemoved),
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}

// handleRAGListDocuments returns metadata about ingested documents.
func (s *Server) handleRAGListDocuments(ctx context.Context, payload []byte) ([]byte, error) {
	if s.ragSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "rag"}
	}

	var req pb.RAGListDocumentsRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	resp, err := s.ragSvc.ListDocuments(ctx, &service.ListRAGDocumentsRequest{
		Namespace: req.GetNamespace(),
		Limit:     int(req.GetLimit()),
		Offset:    int(req.GetOffset()),
	})
	if err != nil {
		return nil, err
	}

	docs := make([]*pb.RAGDocumentInfo, len(resp.Documents))
	for i, d := range resp.Documents {
		docs[i] = &pb.RAGDocumentInfo{
			Id:         d.ID,
			Namespace:  d.Namespace,
			ChunkCount: int32(d.ChunkCount),
			Metadata:   d.Metadata,
		}
	}
	out, err := proto.Marshal(&pb.RAGListDocumentsResponse{Documents: docs, Total: int32(resp.Total)})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}
