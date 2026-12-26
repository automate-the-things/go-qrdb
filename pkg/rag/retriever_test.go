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
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

func TestRetriever_Success(t *testing.T) {
	kvStore := newMockKVStore()
	kvStore.store[ragkey.Members.Chunk("test-ns", "doc1", 0)] = []byte("The quick brown fox")

	vecStore := newMockVecStore(nil, nil)
	vecStore.searchFn = func(_ context.Context, _ *SearchVecRequest) (*SearchVecResponse, error) {
		return &SearchVecResponse{
			Results: []*VecSearchResult{
				{
					ID:       1,
					Distance: 0.1,
					Metadata: map[string]interface{}{
						"doc_id":      "doc1",
						"chunk_index": "0",
					},
				},
			},
		}, nil
	}

	r := NewRetriever(newMockEmbProvider(nil), vecStore, kvStore)
	resp, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "fox",
		Namespace: "test-ns",
		TopK:      5,
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	assert.Equal(t, "The quick brown fox", resp.Results[0].ChunkText)
	assert.Equal(t, "doc1", resp.Results[0].DocumentID)
	assert.Equal(t, 0, resp.Results[0].ChunkIndex)
}

func TestRetriever_EmptyQuery(t *testing.T) {
	r := NewRetriever(newMockEmbProvider(nil), newMockVecStore(nil, nil), newMockKVStore())
	_, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "",
		Namespace: "ns",
	})
	require.Error(t, err)
	assert.IsType(t, &EmptyQueryError{}, err)
}

func TestRetriever_EmptyNamespace(t *testing.T) {
	r := NewRetriever(newMockEmbProvider(nil), newMockVecStore(nil, nil), newMockKVStore())
	_, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "hello",
		Namespace: "",
	})
	require.Error(t, err)
	assert.IsType(t, &InvalidNamespaceError{}, err)
}

func TestRetriever_EmbeddingError(t *testing.T) {
	embProvider := newMockEmbProvider(nil)
	embProvider.embedFn = func(_ context.Context, _ *EmbedRequest) (*EmbedResponse, error) {
		return nil, errors.New("provider down")
	}
	r := NewRetriever(embProvider, newMockVecStore(nil, nil), newMockKVStore())
	_, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "test query",
		Namespace: "ns",
	})
	require.Error(t, err)
	var embErr *EmbeddingError
	assert.True(t, errors.As(err, &embErr))
}

func TestRetriever_SearchError(t *testing.T) {
	vecStore := newMockVecStore(nil, errors.New("index unavailable"))
	r := NewRetriever(newMockEmbProvider(nil), vecStore, newMockKVStore())
	_, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "test query",
		Namespace: "ns",
	})
	require.Error(t, err)
	var retErr *RetrievalError
	assert.True(t, errors.As(err, &retErr))
}

func TestRetriever_MissingChunkText_SkipsResult(t *testing.T) {
	// When a chunk's KV key is missing, the result is silently skipped.
	kvStore := newMockKVStore() // empty store: Get reports the key missing

	vecStore := newMockVecStore(nil, nil)
	vecStore.searchFn = func(_ context.Context, _ *SearchVecRequest) (*SearchVecResponse, error) {
		return &SearchVecResponse{
			Results: []*VecSearchResult{
				{
					ID:       99,
					Distance: 0.05,
					Metadata: map[string]interface{}{
						"doc_id":      "missing-doc",
						"chunk_index": "0",
					},
				},
			},
		}, nil
	}

	r := NewRetriever(newMockEmbProvider(nil), vecStore, kvStore)
	resp, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "something",
		Namespace: "ns",
	})
	require.NoError(t, err)
	// The result is skipped because the KV key doesn't exist.
	assert.Empty(t, resp.Results)
}

func TestRetriever_DefaultTopK(t *testing.T) {
	var capturedK int
	vecStore := newMockVecStore(nil, nil)
	vecStore.searchFn = func(_ context.Context, req *SearchVecRequest) (*SearchVecResponse, error) {
		capturedK = req.K
		return &SearchVecResponse{}, nil
	}

	r := NewRetriever(newMockEmbProvider(nil), vecStore, newMockKVStore())
	_, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "query",
		Namespace: "ns",
		TopK:      0, // should use defaultTopK
	})
	require.NoError(t, err)
	assert.Equal(t, defaultTopK, capturedK)
}

func TestRetriever_MetadataFilter(t *testing.T) {
	var capturedFilter map[string]interface{}
	vecStore := newMockVecStore(nil, nil)
	vecStore.searchFn = func(_ context.Context, req *SearchVecRequest) (*SearchVecResponse, error) {
		capturedFilter = req.MetadataFilter
		return &SearchVecResponse{}, nil
	}

	r := NewRetriever(newMockEmbProvider(nil), vecStore, newMockKVStore())
	_, err := r.Retrieve(context.Background(), &RetrieveRequest{
		Query:     "query",
		Namespace: "ns",
		Filter:    map[string]string{"category": "tech"},
	})
	require.NoError(t, err)
	assert.Equal(t, "tech", capturedFilter["category"])
}

// A chunk text that cannot be read is not a missing one: the query fails with
// the cause rather than answering short.
func TestRetriever_ChunkTextReadError_FailsQuery(t *testing.T) {
	for name, cause := range map[string]error{
		"timeout": context.DeadlineExceeded,
		"wrapped": fmt.Errorf("read failed: %w", errors.New("barrier is sealed")),
	} {
		t.Run(name, func(t *testing.T) {
			kvStore := newMockKVStore()
			kvStore.getFn = func(_ context.Context, key string) ([]byte, error) {
				if key == ragkey.Members.Chunk("ns", "doc1", 0) {
					return []byte("first"), nil
				}
				return nil, cause
			}
			vecStore := newMockVecStore(nil, nil)
			vecStore.searchFn = func(context.Context, *SearchVecRequest) (*SearchVecResponse, error) {
				return &SearchVecResponse{Results: []*VecSearchResult{
					{ID: 1, Metadata: map[string]interface{}{"doc_id": "doc1", "chunk_index": "0"}},
					{ID: 2, Metadata: map[string]interface{}{"doc_id": "doc1", "chunk_index": "1"}},
				}}, nil
			}

			r := NewRetriever(newMockEmbProvider(nil), vecStore, kvStore)
			resp, err := r.Retrieve(context.Background(), &RetrieveRequest{Query: "q", Namespace: "ns"})
			assert.Nil(t, resp)
			var retErr *RetrievalError
			require.ErrorAs(t, err, &retErr)
			assert.ErrorIs(t, err, cause)
		})
	}
}

// Metadata that names the pipeline's own fields does not redirect a result to
// another chunk's text, and the document's other fields are kept.
func TestRetriever_ReservedDocumentMetadata_KeepsChunkReference(t *testing.T) {
	kvStore := newMockKVStore()
	vecStore := newMockVecStore(nil, nil)
	var stored []*VecSearchResult
	vecStore.upsertFn = func(_ context.Context, req *UpsertVecRequest) (*UpsertVecResponse, error) {
		stored = append(stored, &VecSearchResult{ID: req.ID, Metadata: req.Metadata})
		return &UpsertVecResponse{Success: true}, nil
	}
	vecStore.searchFn = func(context.Context, *SearchVecRequest) (*SearchVecResponse, error) {
		return &SearchVecResponse{Results: stored}, nil
	}

	ing := NewIngestor(newMockEmbProvider(nil), vecStore, kvStore, 0)
	_, err := ing.Ingest(context.Background(), &IngestRequest{
		Namespace: "ns",
		Document: &Document{
			ID:   "doc1",
			Text: "aaaaabbbbbccccc",
			Metadata: map[string]string{
				"doc_id": "other", "chunk_index": "0", "namespace": "elsewhere", "source": "manual",
			},
		},
		ChunkConfig: &chunker.Config{Strategy: "fixed", ChunkSize: 5},
	})
	require.NoError(t, err)
	require.Len(t, stored, 3)

	r := NewRetriever(newMockEmbProvider(nil), vecStore, kvStore)
	resp, err := r.Retrieve(context.Background(), &RetrieveRequest{Query: "q", Namespace: "ns"})
	require.NoError(t, err)
	require.Len(t, resp.Results, 3)
	for i, want := range []string{"aaaaa", "bbbbb", "ccccc"} {
		got := resp.Results[i]
		assert.Equal(t, want, got.ChunkText)
		assert.Equal(t, "doc1", got.DocumentID)
		assert.Equal(t, i, got.ChunkIndex)
		assert.Equal(t, "ns", got.Metadata["namespace"])
		assert.Equal(t, "manual", got.Metadata["source"])
	}
}
