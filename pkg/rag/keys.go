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
	"strings"
)

// This file is the only place that knows the names under which the pipeline
// stores a document. Each key function takes the context of the call and
// answers the form the ingestor writes under that context. One form exists,
// so none of them reads the context yet; a second form is chosen here and
// nowhere else.

const (
	keyRoot           = "rag:"
	keySeparator      = ":"
	documentKeySuffix = keySeparator + "meta"
)

// NamespaceKeyPrefix returns the prefix of every key stored for the documents
// of the namespace.
func NamespaceKeyPrefix(_ context.Context, namespace string) string {
	return keyRoot + namespace + keySeparator
}

// DocumentKey returns the key of the document's record.
func DocumentKey(ctx context.Context, namespace, docID string) string {
	return NamespaceKeyPrefix(ctx, namespace) + docID + documentKeySuffix
}

// IsDocumentKey reports whether key, one of those stored under a
// NamespaceKeyPrefix, is the key of a document's record.
func IsDocumentKey(_ context.Context, key string) bool {
	return strings.HasSuffix(key, documentKeySuffix)
}

// ChunkKeyPrefix returns the prefix of the keys of all of the document's
// chunks. Other keys can start with it too, the document's record among them:
// ChunkNumber tells which of the keys found under it are the document's
// chunks.
func ChunkKeyPrefix(ctx context.Context, namespace, docID string) string {
	return NamespaceKeyPrefix(ctx, namespace) + docID + keySeparator
}

// ChunkKey returns the key of the text of the document's chunk with the given
// number, counted from 0.
func ChunkKey(ctx context.Context, namespace, docID string, chunk int) string {
	return ChunkKeyPrefix(ctx, namespace, docID) + strconv.Itoa(chunk)
}

// ChunkNumber returns the number of the document's chunk whose text is stored
// at key. It returns false for a key that ChunkKey does not build for the
// document: the document's record, or a key of another document, also one
// whose ID extends this one.
func ChunkNumber(ctx context.Context, namespace, docID, key string) (int, bool) {
	suffix, ok := strings.CutPrefix(key, ChunkKeyPrefix(ctx, namespace, docID))
	if !ok {
		return 0, false
	}
	chunk, err := strconv.Atoi(suffix)
	if err != nil || chunk < 0 || strconv.Itoa(chunk) != suffix {
		return 0, false
	}
	return chunk, true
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
