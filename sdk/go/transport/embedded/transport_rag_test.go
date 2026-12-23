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

// Tests for the RAG transport surface, which is only compiled under the
// qrdb_vector build tag (see transport_rag.go and transport/rag_types.go).

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestRagChunkConfig(t *testing.T) {
	if got := ragChunkConfig(&transport.RAGIngestRequest{Text: "hello"}); got != nil {
		t.Errorf("expected nil for a request with no chunk options, got %+v", got)
	}

	got := ragChunkConfig(&transport.RAGIngestRequest{
		Text:          "hello",
		ChunkStrategy: "sentence",
		ChunkSize:     512,
		ChunkOverlap:  50,
		ChunkMinSize:  100,
	})
	want := service.ChunkConfig{Strategy: "sentence", ChunkSize: 512, Overlap: 50, MinSize: 100}
	if got == nil || *got != want {
		t.Errorf("ragChunkConfig = %+v, want %+v", got, want)
	}

	// Any one option alone is enough to produce a config.
	if got := ragChunkConfig(&transport.RAGIngestRequest{ChunkMinSize: 1}); got == nil || got.MinSize != 1 {
		t.Errorf("expected a config carrying MinSize=1, got %+v", got)
	}
}

func TestEmbeddedRAG_NilService(t *testing.T) {
	tr := newExtTransport(t)
	ctx := context.Background()
	calls := map[string]func() error{
		"RAGIngestDocument": func() error {
			_, err := tr.RAGIngestDocument(ctx, &transport.RAGIngestRequest{})
			return err
		},
		"RAGQuery": func() error {
			_, err := tr.RAGQuery(ctx, &transport.RAGQueryRequest{})
			return err
		},
		"RAGDeleteDocument": func() error {
			_, err := tr.RAGDeleteDocument(ctx, &transport.RAGDeleteDocumentRequest{})
			return err
		},
		"RAGListDocuments": func() error {
			_, err := tr.RAGListDocuments(ctx, &transport.RAGListDocumentsRequest{})
			return err
		},
	}
	for name, call := range calls {
		var ne *NilServiceError
		if err := call(); !errors.As(err, &ne) {
			t.Errorf("%s: expected NilServiceError, got %T: %v", name, err, err)
		}
	}
}
