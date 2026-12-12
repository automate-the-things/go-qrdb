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
// Mock: EmbeddingServicer
//
// Untagged so every test build of the package sees it: the embedding handler
// tests run without the integration tag, the RAG contract test under every
// tag set.
// ---------------------------------------------------------------------------

type mockEmbeddingService struct {
	embedFn      func(ctx context.Context, req *service.EmbedRequest) (*service.EmbedResponse, error)
	batchEmbedFn func(ctx context.Context, req *service.BatchEmbedRequest) (*service.BatchEmbedResponse, error)
	listModelsFn func(ctx context.Context, req *service.ListEmbeddingModelsRequest) (*service.ListEmbeddingModelsResponse, error)
	registerFn   func(name string, provider service.EmbeddingProvider) error
	deregisterFn func(name string) error
	closeFn      func() error
}

func (m *mockEmbeddingService) Embed(ctx context.Context, req *service.EmbedRequest) (*service.EmbedResponse, error) {
	if m.embedFn != nil {
		return m.embedFn(ctx, req)
	}
	return &service.EmbedResponse{
		Embeddings: [][]float32{{0.1, 0.2, 0.3}},
		Model:      "text-embedding-3-small",
		Cached:     false,
		Usage:      &service.UsageInfo{PromptTokens: 5, TotalTokens: 5},
	}, nil
}

func (m *mockEmbeddingService) BatchEmbed(ctx context.Context, req *service.BatchEmbedRequest) (*service.BatchEmbedResponse, error) {
	if m.batchEmbedFn != nil {
		return m.batchEmbedFn(ctx, req)
	}
	vecs := make([][]float32, len(req.Texts))
	for i := range req.Texts {
		vecs[i] = []float32{float32(i) * 0.1, float32(i) * 0.2}
	}
	return &service.BatchEmbedResponse{
		Embeddings: vecs,
		Model:      "text-embedding-3-small",
		TotalUsage: &service.UsageInfo{PromptTokens: 10, TotalTokens: 10},
	}, nil
}

func (m *mockEmbeddingService) ListModels(ctx context.Context, req *service.ListEmbeddingModelsRequest) (*service.ListEmbeddingModelsResponse, error) {
	if m.listModelsFn != nil {
		return m.listModelsFn(ctx, req)
	}
	return &service.ListEmbeddingModelsResponse{
		Models: []service.ModelInfo{
			{Name: "text-embedding-3-small", Dimensions: 1536, MaxTokens: 8191},
			{Name: "text-embedding-3-large", Dimensions: 3072, MaxTokens: 8191},
		},
	}, nil
}

func (m *mockEmbeddingService) RegisterProvider(name string, provider service.EmbeddingProvider) error {
	if m.registerFn != nil {
		return m.registerFn(name, provider)
	}
	return nil
}

func (m *mockEmbeddingService) DeregisterProvider(name string) error {
	if m.deregisterFn != nil {
		return m.deregisterFn(name)
	}
	return nil
}

func (m *mockEmbeddingService) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}
