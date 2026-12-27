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
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/rag"
)

// The functions below build the names under which the RAG pipeline stores a
// document in the caller's database, and are the ones the pipeline itself
// uses. Pass the context of the call that reads or removes the parts: the
// answer is the form the ingestor writes under that context. Build the names
// anew for each call and do not store them, since the form can change when a
// cluster is upgraded.

// RAGDocumentKey returns the key of the document's record.
func RAGDocumentKey(ctx context.Context, namespace, documentID string) string {
	return rag.DocumentKey(ctx, namespace, documentID)
}

// RAGChunkKeyPrefix returns the prefix of the keys of all of the document's
// chunks. A scan of it can also return the document's record and keys of other
// documents: RAGChunkNumber tells which are the document's chunks.
func RAGChunkKeyPrefix(ctx context.Context, namespace, documentID string) string {
	return rag.ChunkKeyPrefix(ctx, namespace, documentID)
}

// RAGChunkKey returns the key of the text of the document's chunk with the
// given number, counted from 0.
func RAGChunkKey(ctx context.Context, namespace, documentID string, chunk int) string {
	return rag.ChunkKey(ctx, namespace, documentID, chunk)
}

// RAGChunkNumber returns the number of the document's chunk whose text is
// stored at key, and false when key is not one RAGChunkKey builds for the
// document.
func RAGChunkNumber(ctx context.Context, namespace, documentID, key string) (int, bool) {
	return rag.ChunkNumber(ctx, namespace, documentID, key)
}

// RAGChunkVectorID returns the ID, in the vector namespace, of the vector of
// the document's chunk with the given number.
func RAGChunkVectorID(namespace, documentID string, chunk int) uint64 {
	return rag.ChunkVectorID(namespace, documentID, chunk)
}
