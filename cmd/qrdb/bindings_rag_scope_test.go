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
	"context"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ragRecordingTransport is a RAG transport that records the database each
// call ran in and the request it received, and answers canned responses.
type ragRecordingTransport struct {
	database string
	calls    *[]string
	reqs     *[]any

	ingest *transport.RAGIngestResponse
	query  *transport.RAGQueryResponse
	list   *transport.RAGListDocumentsResponse
	del    *transport.RAGDeleteDocumentResponse
}

func (s *ragRecordingTransport) Connect(context.Context) error { return nil }
func (s *ragRecordingTransport) Close() error                  { return nil }
func (s *ragRecordingTransport) Healthy(context.Context) bool  { return true }
func (s *ragRecordingTransport) Request(context.Context, string, any, any) error {
	return nil
}

func (s *ragRecordingTransport) WithDatabase(database string) (transport.Transport, error) {
	cp := *s
	cp.database = transport.NormalizeDatabaseScope(database)
	return &cp, nil
}

func (s *ragRecordingTransport) record(op string, req any) {
	*s.calls = append(*s.calls, s.database+":"+op)
	*s.reqs = append(*s.reqs, req)
}

func (s *ragRecordingTransport) RAGIngestDocument(_ context.Context, req *transport.RAGIngestRequest) (*transport.RAGIngestResponse, error) {
	s.record("RAGIngestDocument", req)
	return s.ingest, nil
}

func (s *ragRecordingTransport) RAGQuery(_ context.Context, req *transport.RAGQueryRequest) (*transport.RAGQueryResponse, error) {
	s.record("RAGQuery", req)
	return s.query, nil
}

func (s *ragRecordingTransport) RAGDeleteDocument(_ context.Context, req *transport.RAGDeleteDocumentRequest) (*transport.RAGDeleteDocumentResponse, error) {
	s.record("RAGDeleteDocument", req)
	return s.del, nil
}

func (s *ragRecordingTransport) RAGListDocuments(_ context.Context, req *transport.RAGListDocumentsRequest) (*transport.RAGListDocumentsResponse, error) {
	s.record("RAGListDocuments", req)
	return s.list, nil
}

// newRAGTestBinding returns a RAGBinding over a recording transport.
func newRAGTestBinding(t *testing.T, tr *ragRecordingTransport) *RAGBinding {
	t.Helper()
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	conn.SetClient(cl)
	return NewRAGBinding(log, conn)
}

// TestRAGBinding_OperationsTargetTheSelectedDatabase proves that the
// database the frontend passes reaches the transport for every RAG call, and
// that an empty name or "system" stays on the unscoped connection.
func TestRAGBinding_OperationsTargetTheSelectedDatabase(t *testing.T) {
	var calls []string
	var reqs []any
	b := newRAGTestBinding(t, &ragRecordingTransport{calls: &calls, reqs: &reqs})

	if _, err := b.IngestDocument("alpha", &transport.RAGIngestRequest{DocumentID: "d", Namespace: "kb"}); err != nil {
		t.Fatalf("IngestDocument(alpha): %v", err)
	}
	if _, err := b.Query("alpha", &transport.RAGQueryRequest{Query: "q", Namespace: "kb"}); err != nil {
		t.Fatalf("Query(alpha): %v", err)
	}
	if _, err := b.ListDocuments("beta", &transport.RAGListDocumentsRequest{Namespace: "kb"}); err != nil {
		t.Fatalf("ListDocuments(beta): %v", err)
	}
	if _, err := b.DeleteDocument("beta", &transport.RAGDeleteDocumentRequest{DocumentID: "d", Namespace: "kb"}); err != nil {
		t.Fatalf("DeleteDocument(beta): %v", err)
	}
	if _, err := b.ListDocuments("", &transport.RAGListDocumentsRequest{Namespace: "kb"}); err != nil {
		t.Fatalf("ListDocuments(unscoped): %v", err)
	}
	if _, err := b.Query("system", &transport.RAGQueryRequest{Query: "q", Namespace: "kb"}); err != nil {
		t.Fatalf("Query(system): %v", err)
	}

	want := []string{
		"alpha:RAGIngestDocument",
		"alpha:RAGQuery",
		"beta:RAGListDocuments",
		"beta:RAGDeleteDocument",
		":RAGListDocuments",
		":RAGQuery",
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %q, want %q", calls, want)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Fatalf("calls = %q, want %q", calls, want)
		}
	}
}

// noRAGTransport is a transport without RAG support.
type noRAGTransport struct{}

func (noRAGTransport) Connect(context.Context) error                   { return nil }
func (noRAGTransport) Close() error                                    { return nil }
func (noRAGTransport) Healthy(context.Context) bool                    { return true }
func (noRAGTransport) Request(context.Context, string, any, any) error { return nil }
func (n noRAGTransport) WithDatabase(string) (transport.Transport, error) {
	return n, nil
}

// TestRAGBinding_TransportWithoutRAGIsFeatureDisabled proves that a
// connection whose transport has no RAG client answers FeatureDisabledError,
// which the page shows as "not configured", and never panics on a nil client.
func TestRAGBinding_TransportWithoutRAGIsFeatureDisabled(t *testing.T) {
	cl, err := sdk.NewClient(noRAGTransport{})
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	conn.SetClient(cl)
	b := NewRAGBinding(log, conn)

	_, err = b.ListDocuments("alpha", &transport.RAGListDocumentsRequest{Namespace: "kb"})
	fde, ok := err.(*FeatureDisabledError)
	if !ok || fde.Feature != "rag" {
		t.Fatalf("err = %T %v, want *FeatureDisabledError{rag}", err, err)
	}
}
