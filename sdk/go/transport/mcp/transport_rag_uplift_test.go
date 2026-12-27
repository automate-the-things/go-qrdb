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

package mcp

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"testing"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Mock service implementation
// ---------------------------------------------------------------------------

// minimalRAGSvc satisfies service.RAGServicer.
type minimalRAGSvc struct {
	ingestErr        error
	queryErr         error
	deleteErr        error
	listDocumentsErr error

	// lastIngest is the request IngestDocument last received.
	lastIngest *service.IngestDocumentRequest
	// lastQuery is the request Query last received.
	lastQuery *service.RAGQueryRequest
	// lastList is the request ListDocuments last received.
	lastList *service.ListRAGDocumentsRequest
}

var _ service.RAGServicer = (*minimalRAGSvc)(nil)

func newMinimalRAGSvc() *minimalRAGSvc { return &minimalRAGSvc{} }

func (m *minimalRAGSvc) IngestDocument(_ context.Context, req *service.IngestDocumentRequest) (*service.IngestDocumentResponse, error) {
	m.lastIngest = req
	if m.ingestErr != nil {
		return nil, m.ingestErr
	}
	return &service.IngestDocumentResponse{DocumentID: req.DocumentID, ChunkCount: 3, Namespace: req.Namespace}, nil
}

func (m *minimalRAGSvc) Query(_ context.Context, req *service.RAGQueryRequest) (*service.RAGQueryResponse, error) {
	m.lastQuery = req
	if m.queryErr != nil {
		return nil, m.queryErr
	}
	return &service.RAGQueryResponse{
		Results: []*service.RAGQueryResult{{ChunkText: "text", Score: 0.9, DocumentID: "doc-1"}},
	}, nil
}

func (m *minimalRAGSvc) DeleteDocument(_ context.Context, req *service.DeleteRAGDocumentRequest) (*service.DeleteRAGDocumentResponse, error) {
	if m.deleteErr != nil {
		return nil, m.deleteErr
	}
	return &service.DeleteRAGDocumentResponse{DocumentID: req.DocumentID, ChunksRemoved: 3}, nil
}

func (m *minimalRAGSvc) ListDocuments(_ context.Context, req *service.ListRAGDocumentsRequest) (*service.ListRAGDocumentsResponse, error) {
	m.lastList = req
	if m.listDocumentsErr != nil {
		return nil, m.listDocumentsErr
	}
	return &service.ListRAGDocumentsResponse{
		Documents: []*service.RAGDocumentInfo{{ID: "doc-1", Namespace: "ns1"}},
	}, nil
}

func (m *minimalRAGSvc) Close() error { return nil }

// ---------------------------------------------------------------------------
// Connection helper
// ---------------------------------------------------------------------------

func connectRAGInProcess(t *testing.T, svc service.RAGServicer) (*Transport, func()) {
	t.Helper()
	srv := mcpapi.NewServer(
		newMockKVService(), newMockAdminService(), ":0",
		mcpapi.WithRAG(svc),
	)
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return tr, func() { _ = tr.Close() }
}

// ---------------------------------------------------------------------------
// RAG — results and service errors
// ---------------------------------------------------------------------------

func TestMCP_RAG_IngestDocument_Success(t *testing.T) {
	tr, cleanup := connectRAGInProcess(t, newMinimalRAGSvc())
	defer cleanup()

	resp, err := tr.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{
		DocumentID: "doc-1", Text: "hello world", Namespace: "ns1",
	})
	if err != nil {
		t.Fatalf("RAGIngestDocument: %v", err)
	}
	if resp.DocumentID != "doc-1" {
		t.Fatalf("unexpected DocumentID: %q", resp.DocumentID)
	}
}

func TestMCP_RAG_IngestDocument_ServiceError(t *testing.T) {
	svc := newMinimalRAGSvc()
	svc.ingestErr = errors.New("ingest failed")
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	_, err := tr.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{DocumentID: "d1"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_RAG_Query_Success(t *testing.T) {
	tr, cleanup := connectRAGInProcess(t, newMinimalRAGSvc())
	defer cleanup()

	resp, err := tr.RAGQuery(context.Background(), &transport.RAGQueryRequest{
		Query: "what is QRDB", Namespace: "ns1", TopK: 5,
	})
	if err != nil {
		t.Fatalf("RAGQuery: %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatal("expected results")
	}
}

func TestMCP_RAG_Query_ServiceError(t *testing.T) {
	svc := newMinimalRAGSvc()
	svc.queryErr = errors.New("query failed")
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	_, err := tr.RAGQuery(context.Background(), &transport.RAGQueryRequest{Query: "x"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_RAG_DeleteDocument_Success(t *testing.T) {
	tr, cleanup := connectRAGInProcess(t, newMinimalRAGSvc())
	defer cleanup()

	resp, err := tr.RAGDeleteDocument(context.Background(), &transport.RAGDeleteDocumentRequest{
		DocumentID: "doc-1", Namespace: "ns1",
	})
	if err != nil {
		t.Fatalf("RAGDeleteDocument: %v", err)
	}
	if resp.DocumentID != "doc-1" {
		t.Fatalf("unexpected DocumentID: %q", resp.DocumentID)
	}
}

func TestMCP_RAG_DeleteDocument_ServiceError(t *testing.T) {
	svc := newMinimalRAGSvc()
	svc.deleteErr = errors.New("not found")
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	_, err := tr.RAGDeleteDocument(context.Background(), &transport.RAGDeleteDocumentRequest{DocumentID: "d1"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestMCP_RAG_ListDocuments_Success(t *testing.T) {
	tr, cleanup := connectRAGInProcess(t, newMinimalRAGSvc())
	defer cleanup()

	resp, err := tr.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{Namespace: "ns1"})
	if err != nil {
		t.Fatalf("RAGListDocuments: %v", err)
	}
	if len(resp.Documents) == 0 {
		t.Fatal("expected documents")
	}
}

func TestMCP_RAG_ListDocuments_ServiceError(t *testing.T) {
	svc := newMinimalRAGSvc()
	svc.listDocumentsErr = errors.New("list failed")
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	_, err := tr.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{Namespace: "ns1"})
	if err == nil {
		t.Fatal("expected error")
	}
}

// ---------------------------------------------------------------------------
// RAG — an answer that is not JSON, and a filtered query
// ---------------------------------------------------------------------------

func TestMCP_RAG_IngestDocument_JSONDecodeError(t *testing.T) {
	tr, cleanup := connectStubInProcess(t, map[string]string{"qrdb_rag_ingest": "not json"})
	defer cleanup()

	_, err := tr.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{
		DocumentID: "doc-test", Namespace: "ns1", Text: "test content",
	})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "RAGIngestDocument" {
		t.Fatalf("error = %T %v, want a RequestError of RAGIngestDocument", err, err)
	}
	var decode *jsonDecodeError
	if !errors.As(err, &decode) {
		t.Fatalf("error = %v, want a JSON decode error", err)
	}
}

func TestMCP_RAG_Query_PathExercise(t *testing.T) {
	svc := newMinimalRAGSvc()
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	// The filter must reach the service, and the service's result the caller.
	resp, err := tr.RAGQuery(context.Background(), &transport.RAGQueryRequest{
		Query: "test query", Namespace: "ns1", TopK: 3,
		Filter: map[string]string{"category": "test"},
	})
	if err != nil {
		t.Fatalf("RAGQuery with filter: %v", err)
	}
	if !maps.Equal(svc.lastQuery.Filter, map[string]string{"category": "test"}) {
		t.Fatalf("filter = %v, want category=test", svc.lastQuery.Filter)
	}
	if len(resp.Results) != 1 {
		t.Fatalf("got %d results, want 1", len(resp.Results))
	}
	if r := resp.Results[0]; r.DocumentID != "doc-1" || r.ChunkText != "text" || r.Score != 0.9 {
		t.Fatalf("result = %+v", *r)
	}
}

// ---------------------------------------------------------------------------
// RAG — every parameter reaches the service
// ---------------------------------------------------------------------------

func TestMCP_RAG_IngestDocument_AllParams(t *testing.T) {
	svc := newMinimalRAGSvc()
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	resp, err := tr.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{
		DocumentID:    "doc-full",
		Text:          "hello world",
		Namespace:     "ns1",
		Model:         "ada-002",
		Provider:      "openai",
		ChunkStrategy: "sentence",
		ChunkSize:     512,
		ChunkOverlap:  50,
		ChunkMinSize:  32,
		Metadata:      map[string]string{"category": "test", "source": "api"},
	})
	if err != nil {
		t.Fatalf("RAGIngestDocument with all params: %v", err)
	}
	if resp.DocumentID != "doc-full" {
		t.Errorf("DocumentID = %q, want %q", resp.DocumentID, "doc-full")
	}
	got := svc.lastIngest
	if got == nil || got.ChunkConfig == nil {
		t.Fatalf("service received no chunk config: %+v", got)
	}
	want := service.ChunkConfig{Strategy: "sentence", ChunkSize: 512, Overlap: 50, MinSize: 32}
	if *got.ChunkConfig != want {
		t.Errorf("ChunkConfig = %+v, want %+v", *got.ChunkConfig, want)
	}
}

// TestMCP_RAG_IngestDocument_ChunkMinSizeAlone proves chunk_min_size
// reaches the service when it is the only chunk field set.
func TestMCP_RAG_IngestDocument_ChunkMinSizeAlone(t *testing.T) {
	svc := newMinimalRAGSvc()
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	if _, err := tr.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{
		DocumentID:   "doc-min",
		Text:         "hello world",
		Namespace:    "ns1",
		ChunkMinSize: 64,
	}); err != nil {
		t.Fatalf("RAGIngestDocument: %v", err)
	}
	got := svc.lastIngest
	if got == nil || got.ChunkConfig == nil {
		t.Fatalf("service received no chunk config: %+v", got)
	}
	want := service.ChunkConfig{MinSize: 64}
	if *got.ChunkConfig != want {
		t.Errorf("ChunkConfig = %+v, want %+v", *got.ChunkConfig, want)
	}
}

func TestMCP_RAG_Query_AllParams(t *testing.T) {
	svc := newMinimalRAGSvc()
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	_, err := tr.RAGQuery(context.Background(), &transport.RAGQueryRequest{
		Query:     "what is QRDB",
		Namespace: "ns1",
		TopK:      5,
		Model:     "ada-002",
		Provider:  "openai",
		Filter:    map[string]string{"type": "doc"},
	})
	if err != nil {
		t.Fatalf("RAGQuery with all params: %v", err)
	}
	want := &service.RAGQueryRequest{
		Query:     "what is QRDB",
		Namespace: "ns1",
		TopK:      5,
		Model:     "ada-002",
		Provider:  "openai",
		Filter:    map[string]string{"type": "doc"},
	}
	if !reflect.DeepEqual(svc.lastQuery, want) {
		t.Fatalf("the service received %+v, want %+v", *svc.lastQuery, *want)
	}
}

// ---------------------------------------------------------------------------
// RAG — pagination
// ---------------------------------------------------------------------------

func TestMCP_RAG_ListDocuments_WithPagination(t *testing.T) {
	svc := newMinimalRAGSvc()
	tr, cleanup := connectRAGInProcess(t, svc)
	defer cleanup()

	resp, err := tr.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{
		Namespace: "ns1",
		Limit:     10,
		Offset:    5,
	})
	if err != nil {
		t.Fatalf("RAGListDocuments with pagination: %v", err)
	}
	if l := svc.lastList; l.Namespace != "ns1" || l.Limit != 10 || l.Offset != 5 {
		t.Fatalf("the service received %+v, want ns1 limit 10 offset 5", *l)
	}
	if len(resp.Documents) != 1 || resp.Documents[0].ID != "doc-1" {
		t.Fatalf("documents = %+v, want doc-1", resp.Documents)
	}
}
