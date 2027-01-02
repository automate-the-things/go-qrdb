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

package rag

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

// inEachLayout runs test once for each key layout.
func inEachLayout(t *testing.T, test func(t *testing.T, layout ragkey.Layout)) {
	t.Helper()
	for name, layout := range map[string]ragkey.Layout{"this layout": ragkey.Members, "previous layout": ragkey.Colon} {
		t.Run(name, func(t *testing.T) {
			test(t, layout)
		})
	}
}

// TestKeys_StoredBytes pins the bytes of each name: a change of one loses the
// documents already stored.
func TestKeys_StoredBytes(t *testing.T) {
	ctx := t.Context()
	assert.Equal(t, "rag:a:b\x00\x00", NamespaceKeyPrefix(ctx, "a:b"))
	assert.Equal(t, "rag:a:b\x00\x00c:d\x00\x00record\x00\x00", DocumentKey(ctx, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b\x00\x00c:d\x00\x00chunk\x00\x00", ChunkKeyPrefix(ctx, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b\x00\x00c:d\x00\x00chunk\x00\x0012\x00\x00", ChunkKey(ctx, "a:b", "c:d", 12))
	assert.Equal(t, uint64(0x9e60692b81d4ff4a), ChunkVectorID("a:b", "c:d", 12))

	previous := ragkey.WithLayout(ctx, ragkey.Colon)
	assert.Equal(t, "rag:a:b:", NamespaceKeyPrefix(previous, "a:b"))
	assert.Equal(t, "rag:a:b:c:d:meta", DocumentKey(previous, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b:c:d:", ChunkKeyPrefix(previous, "a:b", "c:d"))
	assert.Equal(t, "rag:a:b:c:d:12", ChunkKey(previous, "a:b", "c:d", 12))
}

func TestIsDocumentKey(t *testing.T) {
	inEachLayout(t, func(t *testing.T, layout ragkey.Layout) {
		ctx := ragkey.WithLayout(t.Context(), layout)
		assert.True(t, IsDocumentKey(ctx, DocumentKey(ctx, "n:s", "d:0")))
		assert.False(t, IsDocumentKey(ctx, ChunkKey(ctx, "n:s", "d:meta", 0)))
		assert.False(t, IsDocumentKey(ctx, ChunkKey(ctx, "n:s", "record", 0)))
		assert.False(t, IsDocumentKey(ctx, NamespaceKeyPrefix(ctx, "n:s")))
		assert.False(t, IsDocumentKey(ctx, ""))
	})
}

func TestChunkNumber(t *testing.T) {
	inEachLayout(t, testChunkNumber)
}

func testChunkNumber(t *testing.T, layout ragkey.Layout) {
	ctx := ragkey.WithLayout(t.Context(), layout)
	for _, n := range []int{0, 9, 10, 12345} {
		got, ok := ChunkNumber(ctx, "n:s", "d:1", ChunkKey(ctx, "n:s", "d:1", n))
		assert.True(t, ok)
		assert.Equal(t, n, got)
	}

	refused := map[string]string{
		"the document's record":           DocumentKey(ctx, "n:s", "d:1"),
		"the chunk prefix alone":          ChunkKeyPrefix(ctx, "n:s", "d:1"),
		"a document whose ID extends it":  ChunkKey(ctx, "n:s", "d:1:2", 0),
		"a document whose ID it extends":  ChunkKey(ctx, "n:s", "d", 0),
		"another document":                ChunkKey(ctx, "n:s", "e:1", 0),
		"another namespace":               ChunkKey(ctx, "n:t", "d:1", 0),
		"a number with a sign":            ChunkKeyPrefix(ctx, "n:s", "d:1") + "+1",
		"a negative number":               ChunkKey(ctx, "n:s", "d:1", -1),
		"a number with a leading zero":    ChunkKeyPrefix(ctx, "n:s", "d:1") + "01",
		"a number past the integer range": ChunkKeyPrefix(ctx, "n:s", "d:1") + "99999999999999999999",
		"an empty key":                    "",
	}
	for name, key := range refused {
		t.Run(name, func(t *testing.T) {
			got, ok := ChunkNumber(ctx, "n:s", "d:1", key)
			assert.False(t, ok)
			assert.Zero(t, got)
		})
	}
}

// TestIngest_StoresOnlyBuiltNames ingests documents into stores that record
// every write, and requires the names written to be exactly those the exported
// functions build.
func TestIngest_StoresOnlyBuiltNames(t *testing.T) {
	inEachLayout(t, testIngestStoresOnlyBuiltNames)
}

func testIngestStoresOnlyBuiltNames(t *testing.T, layout ragkey.Layout) {
	ctx := ragkey.WithLayout(t.Context(), layout)
	documents := []struct{ namespace, id string }{
		{"plain", "doc"},
		{"team:docs", "manual:v2"},
		{":", ":"},
		{"a/b c%\x00é", "x:0:meta/\n%3A"},
	}
	for _, d := range documents {
		t.Run(d.namespace+"|"+d.id, func(t *testing.T) {
			var keys []string
			kv := newMockKVStore()
			kv.putFn = func(_ context.Context, key string, value []byte) error {
				keys = append(keys, key)
				kv.store[key] = value
				return nil
			}
			var ids []uint64
			vec := newMockVecStore(nil, nil)
			vec.upsertFn = func(_ context.Context, req *UpsertVecRequest) (*UpsertVecResponse, error) {
				assert.Equal(t, d.namespace, req.Namespace)
				ids = append(ids, req.ID)
				return &UpsertVecResponse{Success: true}, nil
			}

			resp, err := NewIngestor(newMockEmbProvider(nil), vec, kv, 0).Ingest(ctx, &IngestRequest{
				Document:    &Document{ID: d.id, Text: "one two three four five six seven eight nine ten"},
				Namespace:   d.namespace,
				ChunkConfig: &chunker.Config{Strategy: "fixed", ChunkSize: 4, MinSize: 1},
			})
			require.NoError(t, err)
			require.Greater(t, resp.ChunkCount, 10, "chunk numbers of more than one digit")

			wantKeys := []string{DocumentKey(ctx, d.namespace, d.id)}
			var wantIDs []uint64
			for i := range resp.ChunkCount {
				wantKeys = append(wantKeys, ChunkKey(ctx, d.namespace, d.id, i))
				wantIDs = append(wantIDs, ChunkVectorID(d.namespace, d.id, i))
			}
			assert.ElementsMatch(t, wantKeys, keys)
			assert.ElementsMatch(t, wantIDs, ids)

			listed, err := kv.Scan(ctx, ChunkKeyPrefix(ctx, d.namespace, d.id))
			require.NoError(t, err)
			var numbers []int
			for key := range listed {
				if n, ok := ChunkNumber(ctx, d.namespace, d.id, key); ok {
					numbers = append(numbers, n)
				}
			}
			var want []int
			for i := range resp.ChunkCount {
				want = append(want, i)
			}
			assert.ElementsMatch(t, want, numbers)
		})
	}
}
