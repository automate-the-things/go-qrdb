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
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/internal/ragkey"
	"github.com/jeremyhahn/go-qrdb/pkg/rag/chunker"
)

// Ingestor implements the document ingestion pipeline: chunk → embed → store.
type Ingestor struct {
	embProvider EmbedProvider
	vectorStore VectorStore
	kvStore     KVStore
	maxDocSize  int64
}

// NewIngestor creates an Ingestor backed by the supplied provider instances.
// maxDocSize is the maximum document byte length (0 means unlimited).
func NewIngestor(
	embProvider EmbedProvider,
	vectorStore VectorStore,
	kvStore KVStore,
	maxDocSize int64,
) *Ingestor {
	return &Ingestor{
		embProvider: embProvider,
		vectorStore: vectorStore,
		kvStore:     kvStore,
		maxDocSize:  maxDocSize,
	}
}

// leftovers is what the stored versions of a document hold that the version
// about to replace them does not overwrite.
type leftovers struct {
	// chunks is in ascending order of number.
	chunks []staleChunk

	// record is the key of the document's record in the layout not in force,
	// or empty.
	record string
}

// staleChunk is one chunk of a stored version of a document.
type staleChunk struct {
	number int

	// vector is set when no chunk of the new version has this number. A
	// chunk's vector ID is the same in either key layout, so the vector of a
	// number the new version has is the new version's.
	vector bool

	// texts holds the keys of the chunk's text to remove.
	texts []string
}

// findLeftovers returns what a re-ingest that produces keep chunks leaves
// behind: the chunks numbered keep and above, and every text and the record
// stored in the key layout not in force, where the document was ingested
// before the layout changed.
//
// A key of the layout not in force that another document can have as well
// (ragkey.Layout.Shared) is not returned, because it does not tell whose text
// it holds. The chunk's vector is: its ID names this document alone.
func (ing *Ingestor) findLeftovers(ctx context.Context, namespace, docID string, keep int) (leftovers, error) {
	var found leftovers
	inForce := ragkey.FromContext(ctx)
	byNumber := make(map[int]staleChunk)
	for _, keys := range []ragkey.Layout{inForce, inForce.Other()} {
		stored, err := ing.kvStore.Scan(ctx, keys.DocumentPrefix(namespace, docID))
		if err != nil {
			return leftovers{}, &StoreError{Op: "list stored chunks", Cause: err}
		}
		replaced := keys != inForce
		removable := !replaced || !keys.Shared(namespace, docID)
		for key := range stored {
			number, isChunk := keys.ChunkNumber(key, namespace, docID)
			if !isChunk {
				if replaced && removable && key == keys.Record(namespace, docID) {
					found.record = key
				}
				continue
			}
			if number < keep && (!replaced || !removable) {
				continue
			}
			c := byNumber[number]
			c.number, c.vector = number, number >= keep
			if removable {
				c.texts = append(c.texts, key)
			}
			byNumber[number] = c
		}
	}
	found.chunks = slices.SortedFunc(maps.Values(byNumber), func(a, b staleChunk) int {
		return cmp.Compare(a.number, b.number)
	})
	return found, nil
}

// remove deletes the leftovers: each chunk's vector and then its text, and
// last the record. The vector goes before the text, so a failure part way
// leaves the text, and the next re-ingest or removal of the document finds
// the chunk again and retries.
func (ing *Ingestor) remove(ctx context.Context, namespace, docID string, old leftovers) error {
	for _, c := range old.chunks {
		if c.vector {
			if err := ing.vectorStore.DeleteVector(ctx, namespace, ChunkVectorID(namespace, docID, c.number)); err != nil {
				return &StoreError{Op: "remove chunk vector", Cause: err}
			}
		}
		for _, key := range c.texts {
			if err := ing.kvStore.Delete(ctx, key); err != nil {
				return &StoreError{Op: "remove chunk text", Cause: err}
			}
		}
	}
	if old.record != "" {
		if err := ing.kvStore.Delete(ctx, old.record); err != nil {
			return &StoreError{Op: "remove replaced document record", Cause: err}
		}
	}
	return nil
}

// RemoveChunks removes every chunk stored for the document, in either key
// layout, each one's vector and then its text, and leaves the document record
// to the caller, who removes it only once RemoveChunks has succeeded. A record
// in the layout not in force, which the caller does not know, goes with the
// chunks. The chunk text and the vectors live in separate stores with no
// shared transaction, so the removal is retryable rather than atomic: a
// failure returns a StoreError, and the next call lists the chunks whose text
// remains and removes them again.
func (ing *Ingestor) RemoveChunks(ctx context.Context, namespace, docID string) error {
	old, err := ing.findLeftovers(ctx, namespace, docID, 0)
	if err != nil {
		return err
	}
	return ing.remove(ctx, namespace, docID, old)
}

// documentIDNotTextError is the cause of the ChunkingError a document is
// refused with when its ID is not valid UTF-8.
type documentIDNotTextError struct {
	documentID string
}

func (e *documentIDNotTextError) Error() string {
	return "document ID " + strconv.Quote(e.documentID) + " is not valid UTF-8"
}

// checkNames refuses a namespace or document ID that is not valid UTF-8. Both
// are part of every key the document is stored under, and a generic list or
// scan carries keys as text.
func checkNames(namespace, docID string) error {
	if !utf8.ValidString(namespace) {
		return &InvalidNamespaceError{Namespace: namespace}
	}
	if !utf8.ValidString(docID) {
		return &ChunkingError{Cause: &documentIDNotTextError{documentID: docID}}
	}
	return nil
}

// Ingest validates the document, chunks it, embeds the chunks, stores the
// embedding vectors, and persists the chunk text and document metadata in the
// KV store. Returns IngestResponse with the number of chunks created.
//
// A namespace or document ID that is not valid UTF-8 is refused before the text
// is embedded, with an InvalidNamespaceError or a ChunkingError.
//
// Ingesting under a document ID already in the namespace replaces that
// document's whole chunk set: chunks are overwritten by index, and every
// chunk the previous version had beyond the new count is removed, vector and
// text, before the document record is rewritten. A previous version stored in
// the other key layout is removed with them. The two stores are separate
// services with no shared transaction, so the replacement is not atomic; it
// is retryable, because the document record is the last write.
func (ing *Ingestor) Ingest(ctx context.Context, req *IngestRequest) (*IngestResponse, error) {
	if req.Document == nil || req.Document.Text == "" {
		return nil, &ChunkingError{Cause: &chunker.EmptyTextError{}}
	}
	if ing.maxDocSize > 0 && int64(len(req.Document.Text)) > ing.maxDocSize {
		return nil, &DocumentTooLargeError{
			Size:    int64(len(req.Document.Text)),
			MaxSize: ing.maxDocSize,
		}
	}
	if req.Namespace == "" {
		return nil, &InvalidNamespaceError{Namespace: ""}
	}
	if err := checkNames(req.Namespace, req.Document.ID); err != nil {
		return nil, err
	}

	// Build the chunker from request config or defaults.
	cfg := req.ChunkConfig
	if cfg == nil {
		cfg = chunker.DefaultConfig()
	}
	ch, err := chunker.New(cfg)
	if err != nil {
		return nil, &ChunkingError{Cause: err}
	}

	chunks, err := ch.Chunk(req.Document.Text)
	if err != nil {
		return nil, &ChunkingError{Cause: err}
	}

	// Collect chunk texts for batch embedding.
	texts := make([]string, len(chunks))
	for i, c := range chunks {
		texts[i] = c.Text
	}

	// Embed all chunks in one batch call.
	embedResp, err := ing.embProvider.BatchEmbed(ctx, &BatchEmbedRequest{
		Texts:    texts,
		Model:    req.Model,
		Provider: req.Provider,
	})
	if err != nil {
		return nil, &EmbeddingError{Cause: err}
	}
	// Checked before anything is written, so a refused reply stores nothing.
	if err := checkEmbeddings(embedResp, len(texts)); err != nil {
		return nil, &EmbeddingError{Cause: err}
	}

	// Ensure the target namespace exists under the caller's tenant before
	// writing any vectors. The dimension is taken from the first embedding.
	// This is idempotent: if the namespace already exists the call succeeds.
	if len(embedResp.Embeddings) > 0 {
		dim := len(embedResp.Embeddings[0])
		if err := ing.vectorStore.EnsureNamespace(ctx, req.Namespace, dim, "cosine"); err != nil {
			return nil, &EmbeddingError{Cause: err}
		}
	}

	// Find what a previous version of the document leaves behind before
	// anything is written, so a failed listing changes nothing.
	old, err := ing.findLeftovers(ctx, req.Namespace, req.Document.ID, len(chunks))
	if err != nil {
		return nil, err
	}

	// Store each chunk's vector and text.
	for i, c := range chunks {
		vecID := ChunkVectorID(req.Namespace, req.Document.ID, i)

		meta := make(map[string]interface{}, len(req.Document.Metadata)+len(c.Metadata)+3)
		for k, v := range req.Document.Metadata {
			meta[k] = v
		}
		for k, v := range c.Metadata {
			meta[k] = v
		}
		// Written last: retrieval finds the chunk's text by these, so a
		// document's own metadata must not replace them.
		meta["doc_id"] = req.Document.ID
		meta["chunk_index"] = strconv.Itoa(i)
		meta["namespace"] = req.Namespace

		_, err = ing.vectorStore.UpsertVector(ctx, &UpsertVecRequest{
			Namespace: req.Namespace,
			ID:        vecID,
			Vector:    embedResp.Embeddings[i],
			Metadata:  meta,
		})
		if err != nil {
			return nil, &EmbeddingError{Cause: err}
		}

		// Persist chunk text in the KV store.
		if err = ing.kvStore.Put(ctx, ChunkKey(ctx, req.Namespace, req.Document.ID, i), []byte(c.Text)); err != nil {
			return nil, &StoreError{Op: "store chunk text", Cause: err}
		}
	}

	// Remove what the previous version left. The document record is written
	// last: until it is, a retry of this ingest lists the same leftovers and
	// removes them again.
	if err := ing.remove(ctx, req.Namespace, req.Document.ID, old); err != nil {
		return nil, err
	}

	// Persist document metadata.
	docInfo := &DocumentInfo{
		ID:         req.Document.ID,
		Namespace:  req.Namespace,
		ChunkCount: len(chunks),
		Metadata:   req.Document.Metadata,
	}
	docJSON, err := json.Marshal(docInfo)
	if err != nil {
		return nil, &StoreError{Op: "encode document record", Cause: err}
	}
	if err = ing.kvStore.Put(ctx, DocumentKey(ctx, req.Namespace, req.Document.ID), docJSON); err != nil {
		return nil, &StoreError{Op: "store document record", Cause: err}
	}

	return &IngestResponse{
		DocumentID: req.Document.ID,
		ChunkCount: len(chunks),
		Namespace:  req.Namespace,
	}, nil
}
