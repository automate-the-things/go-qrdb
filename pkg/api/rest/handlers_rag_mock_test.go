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

package rest

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Mock RAGServicer
//
// Untagged so every test build of the package sees it: the RAG handler tests
// run without the integration tag, the RAG contract test under every tag set.
// ---------------------------------------------------------------------------

type mockRAGService struct {
	ingestFn func(context.Context, *service.IngestDocumentRequest) (*service.IngestDocumentResponse, error)
	queryFn  func(context.Context, *service.RAGQueryRequest) (*service.RAGQueryResponse, error)
	deleteFn func(context.Context, *service.DeleteRAGDocumentRequest) (*service.DeleteRAGDocumentResponse, error)
	listFn   func(context.Context, *service.ListRAGDocumentsRequest) (*service.ListRAGDocumentsResponse, error)
}

var _ service.RAGServicer = (*mockRAGService)(nil)

func (m *mockRAGService) IngestDocument(ctx context.Context, req *service.IngestDocumentRequest) (*service.IngestDocumentResponse, error) {
	if m.ingestFn != nil {
		return m.ingestFn(ctx, req)
	}
	return &service.IngestDocumentResponse{DocumentID: req.DocumentID, ChunkCount: 2, Namespace: req.Namespace}, nil
}

func (m *mockRAGService) Query(ctx context.Context, req *service.RAGQueryRequest) (*service.RAGQueryResponse, error) {
	if m.queryFn != nil {
		return m.queryFn(ctx, req)
	}
	return &service.RAGQueryResponse{
		Results: []*service.RAGQueryResult{
			{ChunkText: "relevant passage", Score: 0.1, DocumentID: "doc1", ChunkIndex: 0},
		},
	}, nil
}

func (m *mockRAGService) DeleteDocument(ctx context.Context, req *service.DeleteRAGDocumentRequest) (*service.DeleteRAGDocumentResponse, error) {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, req)
	}
	return &service.DeleteRAGDocumentResponse{DocumentID: req.DocumentID, ChunksRemoved: 3}, nil
}

func (m *mockRAGService) ListDocuments(ctx context.Context, req *service.ListRAGDocumentsRequest) (*service.ListRAGDocumentsResponse, error) {
	if m.listFn != nil {
		return m.listFn(ctx, req)
	}
	return &service.ListRAGDocumentsResponse{
		Documents: []*service.RAGDocumentInfo{
			{ID: "doc1", Namespace: req.Namespace, ChunkCount: 2},
		},
		Total: 1,
	}, nil
}

func (m *mockRAGService) Close() error { return nil }
