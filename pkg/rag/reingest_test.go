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
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

// memVecStore is a VectorStore that keeps what it is given: a search returns
// every live vector of the namespace, so a vector the pipeline failed to
// remove is visible to the retriever exactly as it would be in a real index.
type memVecStore struct {
	vectors   map[string]map[uint64]map[string]interface{}
	deleteErr error
}

var _ VectorStore = (*memVecStore)(nil)

func newMemVecStore() *memVecStore {
	return &memVecStore{vectors: make(map[string]map[uint64]map[string]interface{})}
}

func (m *memVecStore) UpsertVector(_ context.Context, req *UpsertVecRequest) (*UpsertVecResponse, error) {
	if m.vectors[req.Namespace] == nil {
		m.vectors[req.Namespace] = make(map[uint64]map[string]interface{})
	}
	m.vectors[req.Namespace][req.ID] = req.Metadata
	return &UpsertVecResponse{Success: true}, nil
}

func (m *memVecStore) SearchSimilar(_ context.Context, req *SearchVecRequest) (*SearchVecResponse, error) {
	ids := make([]uint64, 0, len(m.vectors[req.Namespace]))
	for id := range m.vectors[req.Namespace] {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	resp := &SearchVecResponse{}
	for _, id := range ids {
		if len(resp.Results) == req.K {
			break
		}
		resp.Results = append(resp.Results, &VecSearchResult{ID: id, Metadata: m.vectors[req.Namespace][id]})
	}
	return resp, nil
}

func (m *memVecStore) EnsureNamespace(context.Context, string, int, string) error {
	return nil
}

func (m *memVecStore) DeleteVector(_ context.Context, namespace string, id uint64) error {
	if m.deleteErr != nil {
		return m.deleteErr
	}
	delete(m.vectors[namespace], id)
	return nil
}

// smallChunks makes every ten characters a chunk, so a long text has many.
var smallChunks = &chunker.Config{Strategy: "fixed", ChunkSize: 10, Overlap: 0, MinSize: 0}

func ingestText(t *testing.T, ing *Ingestor, docID, text string) *IngestResponse {
	t.Helper()
	return ingestIn(t, ing, ragkey.Members, "ns", docID, text)
}

// ingestIn ingests the document with the layout in force.
func ingestIn(t *testing.T, ing *Ingestor, layout ragkey.Layout, namespace, docID, text string) *IngestResponse {
	t.Helper()
	resp, err := ing.Ingest(ragkey.WithLayout(context.Background(), layout), &IngestRequest{
		Document:    &Document{ID: docID, Text: text},
		Namespace:   namespace,
		ChunkConfig: smallChunks,
	})
	require.NoError(t, err)
	return resp
}

// leftoverChunks returns the chunks a re-ingest of keep chunks would remove.
func leftoverChunks(t *testing.T, ing *Ingestor, docID string, keep int) []staleChunk {
	t.Helper()
	old, err := ing.findLeftovers(context.Background(), "ns", docID, keep)
	require.NoError(t, err)
	return old.chunks
}

// searchTexts returns the texts a query of the namespace finds with the layout
// in force, by document ID and in chunk order.
func searchTexts(t *testing.T, vec VectorStore, kv KVStore, layout ragkey.Layout, namespace string) map[string]string {
	t.Helper()
	resp, err := NewRetriever(newMockEmbProvider(nil), vec, kv).Retrieve(
		ragkey.WithLayout(context.Background(), layout),
		&RetrieveRequest{Query: "text", Namespace: namespace, TopK: 100})
	require.NoError(t, err)
	slices.SortFunc(resp.Results, func(a, b *RetrievalResult) int { return a.ChunkIndex - b.ChunkIndex })
	texts := make(map[string]string)
	for _, res := range resp.Results {
		texts[res.DocumentID] += res.ChunkText
	}
	return texts
}

// documentKeys returns the keys a document of this many chunks is stored under.
func documentKeys(layout ragkey.Layout, namespace, docID string, chunks int) []string {
	keys := []string{layout.Record(namespace, docID)}
	for i := range chunks {
		keys = append(keys, layout.Chunk(namespace, docID, i))
	}
	return keys
}

func TestIngestor_ReingestShorterRemovesOldChunks(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := newMockKVStore()
	ing := NewIngestor(emb, vec, kv, 0)

	long := ingestText(t, ing, "doc", strings.Repeat("old text ", 20))
	require.Greater(t, long.ChunkCount, 5)
	short := ingestText(t, ing, "doc", "new text")
	require.Equal(t, 1, short.ChunkCount)

	resp, err := NewRetriever(emb, vec, kv).Retrieve(context.Background(), &RetrieveRequest{
		Query: "text", Namespace: "ns", TopK: 100,
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1, "only the new version's chunk is searchable")
	assert.Equal(t, "new text", resp.Results[0].ChunkText)
	assert.Len(t, vec.vectors["ns"], 1, "the old version's extra vectors are removed")

	stale := leftoverChunks(t, ing, "doc", 1)
	assert.Empty(t, stale, "the old version's extra chunk text is removed")

	var info DocumentInfo
	require.NoError(t, json.Unmarshal(kv.store[DocumentKey(t.Context(), "ns", "doc")], &info))
	assert.Equal(t, 1, info.ChunkCount)
}

func TestIngestor_ReingestLongerKeepsEveryChunk(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := newMockKVStore()
	ing := NewIngestor(emb, vec, kv, 0)

	ingestText(t, ing, "doc", "new text")
	long := ingestText(t, ing, "doc", strings.Repeat("old text ", 20))

	assert.Len(t, vec.vectors["ns"], long.ChunkCount)
	stale := leftoverChunks(t, ing, "doc", 0)
	assert.Len(t, stale, long.ChunkCount)
}

func TestIngestor_ReingestLeavesDocumentWithLongerIDAlone(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := newMockKVStore()
	ing := NewIngestor(emb, vec, kv, 0)

	other := ingestText(t, ing, "doc:2", strings.Repeat("other ", 20))
	ingestText(t, ing, "doc", strings.Repeat("old text ", 20))
	ingestText(t, ing, "doc", "new text")

	stale := leftoverChunks(t, ing, "doc:2", 0)
	assert.Len(t, stale, other.ChunkCount, "doc:2 keeps every chunk")
	assert.Len(t, vec.vectors["ns"], other.ChunkCount+1)
}

func TestIngestor_ReingestScanErrorWritesNothing(t *testing.T) {
	for name, prefix := range map[string]string{
		"every scan":          "",
		"previous key layout": ragkey.Colon.DocumentPrefix("ns", "doc"),
	} {
		t.Run(name, func(t *testing.T) {
			vec := newMemVecStore()
			kv := &scanErrKVStore{mockKVStore: newMockKVStore(), err: errors.New("scan down"), prefix: prefix}
			ing := NewIngestor(newMockEmbProvider(nil), vec, kv, 0)

			_, err := ing.Ingest(context.Background(), &IngestRequest{
				Document:    &Document{ID: "doc", Text: "new text"},
				Namespace:   "ns",
				ChunkConfig: smallChunks,
			})
			var storeErr *StoreError
			require.ErrorAs(t, err, &storeErr)
			assert.ErrorIs(t, err, kv.err)
			assert.Empty(t, vec.vectors["ns"])
			assert.Empty(t, kv.store)
		})
	}
}

func TestIngestor_ReingestRemovalErrorIsRetryable(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := newMockKVStore()
	ing := NewIngestor(emb, vec, kv, 0)

	long := ingestText(t, ing, "doc", strings.Repeat("old text ", 20))

	vec.deleteErr = errors.New("vector store down")
	_, err := ing.Ingest(context.Background(), &IngestRequest{
		Document:    &Document{ID: "doc", Text: "new text"},
		Namespace:   "ns",
		ChunkConfig: smallChunks,
	})
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, vec.deleteErr)

	var info DocumentInfo
	require.NoError(t, json.Unmarshal(kv.store[DocumentKey(t.Context(), "ns", "doc")], &info))
	assert.Equal(t, long.ChunkCount, info.ChunkCount, "the document record is not rewritten")

	vec.deleteErr = nil
	ingestText(t, ing, "doc", "new text")
	assert.Len(t, vec.vectors["ns"], 1, "the retry removes what the failed ingest left")
}

func TestIngestor_ReingestTextRemovalError(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := &deleteErrKVStore{mockKVStore: newMockKVStore()}
	ing := NewIngestor(emb, vec, kv, 0)

	ingestText(t, ing, "doc", strings.Repeat("old text ", 20))
	kv.err = errors.New("kv down")
	_, err := ing.Ingest(context.Background(), &IngestRequest{
		Document:    &Document{ID: "doc", Text: "new text"},
		Namespace:   "ns",
		ChunkConfig: smallChunks,
	})
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, kv.err)
	assert.Contains(t, err.Error(), "remove chunk text")
}

func TestIngestor_RemoveChunksLeavesNothingSearchable(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := newMockKVStore()
	ing := NewIngestor(emb, vec, kv, 0)

	other := ingestText(t, ing, "doc:2", strings.Repeat("other ", 20))
	ingestText(t, ing, "doc", strings.Repeat("old text ", 20))

	require.NoError(t, ing.RemoveChunks(context.Background(), "ns", "doc"))

	resp, err := NewRetriever(emb, vec, kv).Retrieve(context.Background(), &RetrieveRequest{
		Query: "text", Namespace: "ns", TopK: 100,
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, other.ChunkCount, "only doc:2 is searchable")
	for _, r := range resp.Results {
		assert.Equal(t, "doc:2", r.DocumentID)
	}
	stale := leftoverChunks(t, ing, "doc", 0)
	assert.Empty(t, stale, "every chunk's text is removed")
	assert.Contains(t, kv.store, DocumentKey(t.Context(), "ns", "doc"), "the record is the caller's to remove")
}

func TestIngestor_RemoveChunksErrorIsRetryable(t *testing.T) {
	emb := newMockEmbProvider(nil)
	vec := newMemVecStore()
	kv := newMockKVStore()
	ing := NewIngestor(emb, vec, kv, 0)
	ingestText(t, ing, "doc", strings.Repeat("old text ", 20))

	vec.deleteErr = errors.New("vector store down")
	err := ing.RemoveChunks(context.Background(), "ns", "doc")
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, vec.deleteErr)
	assert.Contains(t, err.Error(), "remove chunk vector")

	vec.deleteErr = nil
	require.NoError(t, ing.RemoveChunks(context.Background(), "ns", "doc"))
	assert.Empty(t, vec.vectors["ns"], "the retry removes every vector")
}

func TestIngestor_RemoveChunksScanError(t *testing.T) {
	kv := &scanErrKVStore{mockKVStore: newMockKVStore(), err: errors.New("scan down")}
	ing := NewIngestor(newMockEmbProvider(nil), newMemVecStore(), kv, 0)

	err := ing.RemoveChunks(context.Background(), "ns", "doc")
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, kv.err)
}

func TestIngestor_StoreErrorsAreStoreErrors(t *testing.T) {
	putErr := errors.New("put failed")
	kv := newMockKVStore()
	kv.putFn = func(context.Context, string, []byte) error { return putErr }
	ing := NewIngestor(newMockEmbProvider(nil), newMemVecStore(), kv, 0)

	_, err := ing.Ingest(context.Background(), &IngestRequest{
		Document:  &Document{ID: "doc", Text: "some text"},
		Namespace: "ns",
	})
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	var chunkErr *ChunkingError
	assert.False(t, errors.As(err, &chunkErr), "a store failure is not a chunking failure")
	assert.ErrorIs(t, err, putErr)
}

// A document stored in one key layout and ingested again in the other leaves
// nothing behind, whether the new version is shorter or longer.
func TestIngestor_ReingestAcrossKeyLayouts(t *testing.T) {
	long := strings.Repeat("old text ", 20)
	for name, tc := range map[string]struct {
		before   ragkey.Layout
		old, new string
	}{
		"shorter, previous layout to this one": {ragkey.Colon, long, "new text"},
		"shorter, this layout to previous one": {ragkey.Members, long, "new text"},
		"longer, previous layout to this one":  {ragkey.Colon, "old text", strings.Repeat("new words ", 6)},
		"longer, this layout to previous one":  {ragkey.Members, "old text", strings.Repeat("new words ", 6)},
	} {
		t.Run(name, func(t *testing.T) {
			vec, kv := newMemVecStore(), newMockKVStore()
			ing := NewIngestor(newMockEmbProvider(nil), vec, kv, 0)
			after := tc.before.Other()

			// Neither neighbour's names join to the document's.
			neighbour := ingestIn(t, ing, tc.before, "ns", "doc2", "a neighbour's text")
			extended := ingestIn(t, ing, tc.before, "ns", "doc:2", "the text of an extended ID")
			ingestIn(t, ing, tc.before, "ns", "doc", tc.old)
			got := ingestIn(t, ing, after, "ns", "doc", tc.new)

			want := slices.Concat(documentKeys(after, "ns", "doc", got.ChunkCount),
				documentKeys(tc.before, "ns", "doc2", neighbour.ChunkCount),
				documentKeys(tc.before, "ns", "doc:2", extended.ChunkCount))
			assert.ElementsMatch(t, want, slices.Collect(maps.Keys(kv.store)))
			assert.Len(t, vec.vectors["ns"], got.ChunkCount+neighbour.ChunkCount+extended.ChunkCount)
			assert.Equal(t, map[string]string{"doc": tc.new}, searchTexts(t, vec, kv, after, "ns"))
			assert.Equal(t, map[string]string{"doc2": "a neighbour's text", "doc:2": "the text of an extended ID"},
				searchTexts(t, vec, kv, tc.before, "ns"))
		})
	}
}

// Removing a document removes what it has in the layout not in force too, the
// record included; the record in the layout in force is the caller's.
func TestIngestor_RemoveChunksAcrossKeyLayouts(t *testing.T) {
	for name, before := range map[string]ragkey.Layout{"previous layout": ragkey.Colon, "this layout": ragkey.Members} {
		t.Run(name, func(t *testing.T) {
			vec, kv := newMemVecStore(), newMockKVStore()
			ing := NewIngestor(newMockEmbProvider(nil), vec, kv, 0)
			ingestIn(t, ing, before, "ns", "doc", strings.Repeat("old text ", 20))

			ctx := ragkey.WithLayout(context.Background(), before.Other())
			require.NoError(t, ing.RemoveChunks(ctx, "ns", "doc"))
			assert.Empty(t, vec.vectors["ns"])
			assert.Empty(t, kv.store)
		})
	}
}

// Two documents whose names join to one text share their keys in the previous
// layout, so a key there does not tell whose text it holds. Replacing or
// removing one of them removes its own vectors and leaves those keys.
func TestIngestor_SharedKeysOfThePreviousLayoutAreLeft(t *testing.T) {
	long := strings.Repeat("the other's text ", 10)
	for names, tc := range map[string]struct{ ns, doc, otherNS, otherDoc string }{
		"colon in the document ID": {"a", "b:c", "a:b", "c"},
		"colon in the namespace":   {"a:b", "c", "a", "b:c"},
	} {
		for verb, again := range map[string]func(t *testing.T, ing *Ingestor) int{
			"re-ingest": func(t *testing.T, ing *Ingestor) int {
				t.Helper()
				return ingestIn(t, ing, ragkey.Members, tc.ns, tc.doc, "new text").ChunkCount
			},
			"remove": func(t *testing.T, ing *Ingestor) int {
				t.Helper()
				require.NoError(t, ing.RemoveChunks(context.Background(), tc.ns, tc.doc))
				return 0
			},
		} {
			t.Run(names+", "+verb, func(t *testing.T) {
				vec, kv := newMemVecStore(), newMockKVStore()
				ing := NewIngestor(newMockEmbProvider(nil), vec, kv, 0)
				ingestIn(t, ing, ragkey.Colon, tc.ns, tc.doc, strings.Repeat("this one's text. ", 10))
				other := ingestIn(t, ing, ragkey.Colon, tc.otherNS, tc.otherDoc, long)
				shared := maps.Clone(kv.store)

				chunks := again(t, ing)

				for key, value := range shared {
					assert.Equal(t, value, kv.store[key], "key %q", key)
				}
				assert.Equal(t, map[string]string{tc.otherDoc: long}, searchTexts(t, vec, kv, ragkey.Colon, tc.otherNS))
				assert.Len(t, vec.vectors[tc.otherNS], other.ChunkCount)

				assert.Len(t, vec.vectors[tc.ns], chunks, "the old version's vectors are removed")
				want := map[string]string{}
				if chunks > 0 {
					want[tc.doc] = "new text"
				}
				assert.Equal(t, want, searchTexts(t, vec, kv, ragkey.Members, tc.ns))
			})
		}
	}
}

// The new record is written only once the old one is gone, so a re-ingest that
// could not remove it is retried.
func TestIngestor_ReingestOldRecordRemovalErrorIsRetryable(t *testing.T) {
	vec, kv := newMemVecStore(), &deleteErrKVStore{mockKVStore: newMockKVStore()}
	ing := NewIngestor(newMockEmbProvider(nil), vec, kv, 0)
	ingestIn(t, ing, ragkey.Colon, "ns", "doc", strings.Repeat("old text ", 20))

	kv.err, kv.key = errors.New("kv down"), ragkey.Colon.Record("ns", "doc")
	_, err := ing.Ingest(context.Background(), &IngestRequest{
		Document:    &Document{ID: "doc", Text: "new text"},
		Namespace:   "ns",
		ChunkConfig: smallChunks,
	})
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, kv.err)
	assert.NotContains(t, kv.store, ragkey.Members.Record("ns", "doc"))

	kv.err = nil
	ingestText(t, ing, "doc", "new text")
	assert.ElementsMatch(t, documentKeys(ragkey.Members, "ns", "doc", 1), slices.Collect(maps.Keys(kv.store)))
	assert.Len(t, vec.vectors["ns"], 1)
}

// scanErrKVStore fails the scan of prefix, or of every prefix when it is empty.
type scanErrKVStore struct {
	*mockKVStore
	err    error
	prefix string
}

func (s *scanErrKVStore) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	if s.prefix != "" && s.prefix != prefix {
		return s.mockKVStore.Scan(ctx, prefix)
	}
	return nil, s.err
}

// deleteErrKVStore fails the delete of key, or of every key when it is empty.
type deleteErrKVStore struct {
	*mockKVStore
	err error
	key string
}

func (s *deleteErrKVStore) Delete(ctx context.Context, key string) error {
	if s.err != nil && (s.key == "" || s.key == key) {
		return s.err
	}
	return s.mockKVStore.Delete(ctx, key)
}
