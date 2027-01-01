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

package sdk

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/rag"
)

func TestRAGStoredKeys_ArePipelineKeys(t *testing.T) {
	ctx := t.Context()
	const ns, id = "team:docs", "manual:v2"

	if got, want := RAGDocumentKey(ctx, ns, id), rag.DocumentKey(ctx, ns, id); got != want {
		t.Errorf("RAGDocumentKey = %q, want %q", got, want)
	}
	if got, want := RAGChunkKeyPrefix(ctx, ns, id), rag.ChunkKeyPrefix(ctx, ns, id); got != want {
		t.Errorf("RAGChunkKeyPrefix = %q, want %q", got, want)
	}
	key := RAGChunkKey(ctx, ns, id, 7)
	if want := rag.ChunkKey(ctx, ns, id, 7); key != want {
		t.Errorf("RAGChunkKey = %q, want %q", key, want)
	}
	if n, ok := RAGChunkNumber(ctx, ns, id, key); !ok || n != 7 {
		t.Errorf("RAGChunkNumber = %d, %v, want 7, true", n, ok)
	}
	if n, ok := RAGChunkNumber(ctx, ns, "manual", key); ok {
		t.Errorf("RAGChunkNumber of another document's key = %d, true, want it refused", n)
	}
	if got, want := RAGChunkVectorID(ns, id, 7), rag.ChunkVectorID(ns, id, 7); got != want {
		t.Errorf("RAGChunkVectorID = %d, want %d", got, want)
	}
}
