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

package rest

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// RAG: RAGIngestDocument / RAGQuery / RAGDeleteDocument / RAGListDocuments
// ===========================================================================

func TestRESTRAGIngestDocument_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/rag/ingest"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, transport.RAGIngestResponse{DocumentID: "doc-1", ChunkCount: 5})
	})
	resp, err := rt.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{
		Text:      "some text",
		Namespace: "docs",
	})
	if err != nil {
		t.Fatalf("RAGIngestDocument: %v", err)
	}
	if resp.DocumentID != "doc-1" {
		t.Errorf("expected doc-1, got %q", resp.DocumentID)
	}
}

func TestRESTRAGIngestDocument_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTRAGIngestDocument_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/rag/ingest"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.RAGIngestDocument(context.Background(), &transport.RAGIngestRequest{Text: "x"})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestRESTRAGQuery_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/rag/query"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, transport.RAGQueryResponse{
			Results: []*transport.RAGQueryResult{{DocumentID: "doc-1", Score: 0.9}},
		})
	})
	resp, err := rt.RAGQuery(context.Background(), &transport.RAGQueryRequest{Query: "what is X"})
	if err != nil {
		t.Fatalf("RAGQuery: %v", err)
	}
	if len(resp.Results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(resp.Results))
	}
}

func TestRESTRAGQuery_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.RAGQuery(context.Background(), &transport.RAGQueryRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTRAGQuery_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/rag/query"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "failed", http.StatusInternalServerError)
	})
	_, err := rt.RAGQuery(context.Background(), &transport.RAGQueryRequest{Query: "q"})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestRESTRAGDeleteDocument_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/rag/documents/delete"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, transport.RAGDeleteDocumentResponse{DocumentID: "doc-1", ChunksRemoved: 5})
	})
	resp, err := rt.RAGDeleteDocument(context.Background(), &transport.RAGDeleteDocumentRequest{DocumentID: "doc-1"})
	if err != nil {
		t.Fatalf("RAGDeleteDocument: %v", err)
	}
	if resp.DocumentID != "doc-1" {
		t.Errorf("expected DocumentID doc-1, got %q", resp.DocumentID)
	}
}

func TestRESTRAGDeleteDocument_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.RAGDeleteDocument(context.Background(), &transport.RAGDeleteDocumentRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTRAGDeleteDocument_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/rag/documents/delete"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.RAGDeleteDocument(context.Background(), &transport.RAGDeleteDocumentRequest{DocumentID: "x"})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}

func TestRESTRAGListDocuments_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/v1/rag/documents"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, transport.RAGListDocumentsResponse{
			Documents: []*transport.RAGDocumentInfo{{ID: "doc-1"}},
			Total:     1,
		})
	})
	resp, err := rt.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{
		Namespace: "docs",
		Limit:     10,
		Offset:    0,
	})
	if err != nil {
		t.Fatalf("RAGListDocuments: %v", err)
	}
	if len(resp.Documents) != 1 {
		t.Fatalf("expected 1 document, got %d", len(resp.Documents))
	}
}

func TestRESTRAGListDocuments_WithOffsetLimit(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var query url.Values
	rs.handle(pathPrefix(http.MethodGet, "/v1/rag/documents"), func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.Query()
		writeJSON(w, transport.RAGListDocumentsResponse{})
	})
	_, err := rt.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{
		Limit:  5,
		Offset: 10,
	})
	if err != nil {
		t.Fatalf("RAGListDocuments: %v", err)
	}
	if query.Get("limit") != "5" || query.Get("offset") != "10" {
		t.Errorf("query = %v, want limit 5 and offset 10", query)
	}
}

func TestRESTRAGListDocuments_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTRAGListDocuments_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/v1/rag/documents"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "failed", http.StatusServiceUnavailable)
	})
	_, err := rt.RAGListDocuments(context.Background(), &transport.RAGListDocumentsRequest{})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("expected RequestError, got %T", err)
	}
}
