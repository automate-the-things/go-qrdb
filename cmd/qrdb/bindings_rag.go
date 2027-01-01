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

package main

import (
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// RAGBinding exposes RAG ingestion and semantic retrieval to the Wails
// frontend. Like VectorBinding, every method takes the database the frontend
// has selected as its first argument.
type RAGBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewRAGBinding creates a new RAGBinding backed by the given connection.
func NewRAGBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *RAGBinding {
	return &RAGBinding{logger: log, conn: conn}
}

// scopedClient returns the active connection's RAG client scoped to
// database. An empty name or "system" is the unscoped client. A transport
// without RAG support reports the feature as disabled.
func (b *RAGBinding) scopedClient(database string) (transport.RAGClient, error) {
	cl, err := b.conn.loadClient()
	if err != nil {
		return nil, err
	}
	scoped, err := cl.DatabaseScoped(database)
	if err != nil {
		return nil, err
	}
	rc := scoped.RAG()
	if rc == nil {
		return nil, &FeatureDisabledError{Feature: "rag"}
	}
	return rc, nil
}

// IngestDocument chunks, embeds and stores a document.
func (b *RAGBinding) IngestDocument(database string, req *transport.RAGIngestRequest) (*transport.RAGIngestResponse, error) {
	b.logger.Debug("IngestDocument called")
	rc, err := b.scopedClient(database)
	if err != nil {
		b.logger.Error("IngestDocument failed", "error", err)
		return nil, err
	}
	resp, err := rc.RAGIngestDocument(context.Background(), req)
	if err != nil {
		b.logger.Error("IngestDocument failed", "error", err)
		return nil, err
	}
	b.logger.Debug("IngestDocument completed")
	return resp, nil
}

// Query returns the chunks closest to the query text.
func (b *RAGBinding) Query(database string, req *transport.RAGQueryRequest) (*transport.RAGQueryResponse, error) {
	b.logger.Debug("Query called")
	rc, err := b.scopedClient(database)
	if err != nil {
		b.logger.Error("Query failed", "error", err)
		return nil, err
	}
	resp, err := rc.RAGQuery(context.Background(), req)
	if err != nil {
		b.logger.Error("Query failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Query completed")
	return resp, nil
}

// ListDocuments returns one page of a namespace's documents.
func (b *RAGBinding) ListDocuments(database string, req *transport.RAGListDocumentsRequest) (*transport.RAGListDocumentsResponse, error) {
	b.logger.Debug("ListDocuments called")
	rc, err := b.scopedClient(database)
	if err != nil {
		b.logger.Error("ListDocuments failed", "error", err)
		return nil, err
	}
	resp, err := rc.RAGListDocuments(context.Background(), req)
	if err != nil {
		b.logger.Error("ListDocuments failed", "error", err)
		return nil, err
	}
	b.logger.Debug("ListDocuments completed")
	return resp, nil
}

// DeleteDocument deletes a document and all its chunks.
func (b *RAGBinding) DeleteDocument(database string, req *transport.RAGDeleteDocumentRequest) (*transport.RAGDeleteDocumentResponse, error) {
	b.logger.Debug("DeleteDocument called")
	rc, err := b.scopedClient(database)
	if err != nil {
		b.logger.Error("DeleteDocument failed", "error", err)
		return nil, err
	}
	resp, err := rc.RAGDeleteDocument(context.Background(), req)
	if err != nil {
		b.logger.Error("DeleteDocument failed", "error", err)
		return nil, err
	}
	b.logger.Debug("DeleteDocument completed")
	return resp, nil
}
