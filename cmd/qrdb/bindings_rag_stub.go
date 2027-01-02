//go:build !qrdb_vector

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
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// RAGBinding is a stub that returns FeatureDisabledError for all methods
// when the vector feature, which RAG stores its chunks in, is not compiled
// in. The transport's RAG types are built only under qrdb_vector, so the
// stub's requests and answers are untyped.
type RAGBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewRAGBinding creates a new RAGBinding backed by the given connection.
func NewRAGBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *RAGBinding {
	return &RAGBinding{logger: log, conn: conn}
}

// IngestDocument returns a FeatureDisabledError.
func (b *RAGBinding) IngestDocument(_ string, _ map[string]any) (map[string]any, error) {
	return nil, &FeatureDisabledError{Feature: "rag"}
}

// Query returns a FeatureDisabledError.
func (b *RAGBinding) Query(_ string, _ map[string]any) (map[string]any, error) {
	return nil, &FeatureDisabledError{Feature: "rag"}
}

// ListDocuments returns a FeatureDisabledError.
func (b *RAGBinding) ListDocuments(_ string, _ map[string]any) (map[string]any, error) {
	return nil, &FeatureDisabledError{Feature: "rag"}
}

// DeleteDocument returns a FeatureDisabledError.
func (b *RAGBinding) DeleteDocument(_ string, _ map[string]any) (map[string]any, error) {
	return nil, &FeatureDisabledError{Feature: "rag"}
}
