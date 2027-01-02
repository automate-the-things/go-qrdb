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
	"hash/fnv"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
)

// This file builds the names under which the pipeline stores a document. Each
// key function takes the context of the call and answers the form of the layout
// ragkey.WithLayout put in it, or of ragkey.Members when it holds none. The RAG
// service puts the layout in force there, so the pipeline's calls agree with
// each other. A caller outside this module cannot, and always gets the Members
// form, also in a cluster that still stores the previous one because not every
// member supports Members. The forms are declared in internal/ragkey.

// NamespaceKeyPrefix returns the prefix of every key stored for the documents
// of the namespace.
func NamespaceKeyPrefix(ctx context.Context, namespace string) string {
	return ragkey.FromContext(ctx).NamespacePrefix(namespace)
}

// DocumentKey returns the key of the document's record.
func DocumentKey(ctx context.Context, namespace, docID string) string {
	return ragkey.FromContext(ctx).Record(namespace, docID)
}

// IsDocumentKey reports whether key, one of those stored under a
// NamespaceKeyPrefix, is the key of a document's record.
func IsDocumentKey(ctx context.Context, key string) bool {
	return ragkey.FromContext(ctx).IsRecord(key)
}

// ChunkKeyPrefix returns the prefix of the keys of all of the document's
// chunks. Other keys can start with it too, the document's record among them:
// ChunkNumber tells which of the keys found under it are the document's
// chunks.
func ChunkKeyPrefix(ctx context.Context, namespace, docID string) string {
	return ragkey.FromContext(ctx).ChunkPrefix(namespace, docID)
}

// ChunkKey returns the key of the text of the document's chunk with the given
// number, counted from 0.
func ChunkKey(ctx context.Context, namespace, docID string, chunk int) string {
	return ragkey.FromContext(ctx).Chunk(namespace, docID, chunk)
}

// ChunkNumber returns the number of the document's chunk whose text is stored
// at key. It returns false for a key that ChunkKey does not build for the
// document: the document's record, or a key of another document, also one
// whose ID extends this one.
func ChunkNumber(ctx context.Context, namespace, docID, key string) (int, bool) {
	return ragkey.FromContext(ctx).ChunkNumber(key, namespace, docID)
}

// ChunkVectorID returns the ID, in the vector namespace, of the vector of the
// document's chunk with the given number: the FNV-64a hash of the namespace,
// the document ID and the number.
func ChunkVectorID(namespace, docID string, chunk int) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(docID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strconv.Itoa(chunk)))
	return h.Sum64()
}
