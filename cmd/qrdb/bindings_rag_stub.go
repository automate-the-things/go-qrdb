//go:build !qrdb_vector

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
