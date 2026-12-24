//go:build qrdb_vector && !integration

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

package main

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRAGBinding_PassesRequestsAndResponsesThrough proves that each method
// hands the frontend's request to the SDK's RAG client unchanged and returns
// the client's answer unchanged.
func TestRAGBinding_PassesRequestsAndResponsesThrough(t *testing.T) {
	var calls []string
	var reqs []any
	tr := &ragRecordingTransport{
		calls:  &calls,
		reqs:   &reqs,
		ingest: &transport.RAGIngestResponse{DocumentID: "d1", ChunkCount: 3, Namespace: "kb"},
		query: &transport.RAGQueryResponse{Results: []*transport.RAGQueryResult{
			{ChunkText: "b", Score: 0.2, DocumentID: "d2", ChunkIndex: 1},
			{ChunkText: "a", Score: 0.9, DocumentID: "d1", ChunkIndex: 0},
		}},
		list: &transport.RAGListDocumentsResponse{
			Documents: []*transport.RAGDocumentInfo{{ID: "d1", Namespace: "kb", ChunkCount: 3}},
			Total:     7,
		},
		del: &transport.RAGDeleteDocumentResponse{DocumentID: "d1", ChunksRemoved: 3},
	}
	b := newRAGTestBinding(t, tr)

	ingestReq := &transport.RAGIngestRequest{
		DocumentID: "d1", Text: "t", Namespace: "kb", Metadata: map[string]string{"k": "v"}, ChunkSize: 64,
	}
	ingestResp, err := b.IngestDocument("db", ingestReq)
	if err != nil {
		t.Fatalf("IngestDocument: %v", err)
	}
	queryReq := &transport.RAGQueryRequest{Query: "q", Namespace: "kb", TopK: 2, Filter: map[string]string{"k": "v"}}
	queryResp, err := b.Query("db", queryReq)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	listReq := &transport.RAGListDocumentsRequest{Namespace: "kb", Limit: 5, Offset: 5}
	listResp, err := b.ListDocuments("db", listReq)
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	delReq := &transport.RAGDeleteDocumentRequest{DocumentID: "d1", Namespace: "kb"}
	delResp, err := b.DeleteDocument("db", delReq)
	if err != nil {
		t.Fatalf("DeleteDocument: %v", err)
	}

	wantReqs := []any{ingestReq, queryReq, listReq, delReq}
	if len(reqs) != len(wantReqs) {
		t.Fatalf("got %d requests, want %d", len(reqs), len(wantReqs))
	}
	for i := range wantReqs {
		if reqs[i] != wantReqs[i] {
			t.Errorf("request %d = %v, want the frontend's request %v", i, reqs[i], wantReqs[i])
		}
	}
	if ingestResp != tr.ingest {
		t.Errorf("IngestDocument answer = %+v, want %+v", ingestResp, tr.ingest)
	}
	if queryResp != tr.query || queryResp.Results[0].DocumentID != "d2" {
		t.Errorf("Query answer = %+v, want %+v in the transport's order", queryResp, tr.query)
	}
	if listResp != tr.list {
		t.Errorf("ListDocuments answer = %+v, want %+v", listResp, tr.list)
	}
	if delResp != tr.del {
		t.Errorf("DeleteDocument answer = %+v, want %+v", delResp, tr.del)
	}
}
