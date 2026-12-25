//go:build qrdb_vector

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package rag

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/embedding"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

func TestIngestor_RefusesIncompleteReplyAndStoresNothing(t *testing.T) {
	// fill returns n vectors of one element.
	fill := func(n int) [][]float32 {
		vecs := make([][]float32, n)
		for i := range vecs {
			vecs[i] = []float32{1}
		}
		return vecs
	}
	replies := map[string]func(n int) *BatchEmbedResponse{
		"short":       func(n int) *BatchEmbedResponse { return &BatchEmbedResponse{Embeddings: fill(n - 1)} },
		"long":        func(n int) *BatchEmbedResponse { return &BatchEmbedResponse{Embeddings: fill(n + 1)} },
		"none":        func(int) *BatchEmbedResponse { return &BatchEmbedResponse{} },
		"nil":         func(int) *BatchEmbedResponse { return nil },
		"last vector": func(n int) *BatchEmbedResponse { return &BatchEmbedResponse{Embeddings: append(fill(n-1), []float32{})} },
	}
	for name, reply := range replies {
		t.Run(name, func(t *testing.T) {
			chunks := 0
			provider := newMockEmbProviderWithFn(func(_ context.Context, req *BatchEmbedRequest) (*BatchEmbedResponse, error) {
				chunks = len(req.Texts)
				return reply(chunks), nil
			})
			vecStore := newMockVecStore(nil, nil)
			vecStore.ensureNamespaceFn = func(context.Context, string, int, string) error {
				t.Error("the namespace was created")
				return nil
			}
			vecStore.upsertFn = func(context.Context, *UpsertVecRequest) (*UpsertVecResponse, error) {
				t.Error("a vector was stored")
				return &UpsertVecResponse{Success: true}, nil
			}
			kvStore := newMockKVStore()

			_, err := NewIngestor(provider, vecStore, kvStore, 0).Ingest(context.Background(), &IngestRequest{
				Document:    &Document{ID: "doc1", Text: "one two three four five six seven eight nine ten"},
				Namespace:   "ns",
				ChunkConfig: &chunker.Config{Strategy: "fixed", ChunkSize: 10},
			})
			require.Greater(t, chunks, 1, "the document must have several chunks")
			var embedErr *EmbeddingError
			require.ErrorAs(t, err, &embedErr)
			var empty *embedding.EmptyResponseError
			require.ErrorAs(t, err, &empty)
			assert.Empty(t, kvStore.store)
		})
	}
}

func TestRetriever_RefusesEmptyQueryVector(t *testing.T) {
	provider := &mockEmbProvider{embedFn: func(context.Context, *EmbedRequest) (*EmbedResponse, error) {
		return &EmbedResponse{Embeddings: [][]float32{{}}}, nil
	}}
	vecStore := newMockVecStore(nil, nil)
	vecStore.searchFn = func(context.Context, *SearchVecRequest) (*SearchVecResponse, error) {
		t.Error("the search ran with an empty vector")
		return &SearchVecResponse{}, nil
	}
	_, err := NewRetriever(provider, vecStore, newMockKVStore()).Retrieve(context.Background(), &RetrieveRequest{Query: "q", Namespace: "ns"})
	var empty *EmptyEmbeddingsError
	require.ErrorAs(t, err, &empty)
}
