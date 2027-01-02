# RAG — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Ingest document | `POST /v1/rag/ingest` | `RAGIngestDocument` | `rag.IngestDocument` | `qrdb_rag_ingest` | `RAGClient.RAGIngestDocument` | `rag:ingest` |
| Query | `POST /v1/rag/query` | `RAGQuery` | `rag.Query` | `qrdb_rag_query` | `RAGClient.RAGQuery` | `rag:query` |
| List documents | `GET /v1/rag/documents` | `RAGListDocuments` | `rag.ListDocuments` | `qrdb_rag_list_documents` | `RAGClient.RAGListDocuments` | `rag:list_documents` |
| Delete document | `POST /v1/rag/documents/delete` | `RAGDeleteDocument` | `rag.DeleteDocument` | `qrdb_rag_delete_document` | `RAGClient.RAGDeleteDocument` | `rag:delete_document` |

All four are present on all six transports. Routes are registered only when the
RAG service is wired (`server.WithRAG`), which requires an embedding service.

Delete is a `POST` to `/v1/rag/documents/delete` rather than a `DELETE` on the
document path, because the request carries both a document ID and a namespace.

## Schemas

`POST /v1/rag/ingest` — `RAGIngestRequest`:

```json
{ "document_id": "manual-v2", "text": "...", "namespace": "docs",
  "model": "mxbai-embed-large", "provider": "ollama",
  "metadata": { "source": "manual.pdf", "language": "en" },
  "chunk_strategy": "paragraph", "chunk_size": 512,
  "chunk_overlap": 50, "chunk_min_size": 100 }
```

`chunk_strategy` is `fixed`, `sentence` or `paragraph`; an omitted or zero
chunk field takes the node's `rag` configuration default
(`default_chunk_strategy`, `default_chunk_size`, `default_overlap`; built in
`fixed`, 512, 50) and `chunk_min_size` takes 100. Response:

```json
{ "document_id": "manual-v2", "chunk_count": 37, "namespace": "docs" }
```

`POST /v1/rag/query` — `RAGQueryRequest`:

```json
{ "query": "how do I rotate the barrier key?", "namespace": "docs",
  "top_k": 5, "model": "mxbai-embed-large", "provider": "ollama",
  "filter": { "source": "manual.pdf" } }
```

`filter` keeps only the chunks whose metadata holds every given value. The
query looks past the nearest chunks that do not match until it has `top_k`
matches or the index offers no more; it then returns the matches it has. **It has no CLI flag** — it is reachable through the SDK and this API
only.

`doc_id`, `chunk_index` and `namespace` in a chunk's metadata are always the
pipeline's own values: a document's metadata cannot replace them.

Response — `RAGQueryResponse`:

```json
{ "results": [
    { "chunk_text": "...", "score": 0.87,
      "document_id": "manual-v2", "chunk_index": 12,
      "metadata": { "source": "manual.pdf" } } ] }
```

Results are ordered by `score`, best first, bounded by `top_k`. The score's
scale follows the vector namespace's distance metric.

`GET /v1/rag/documents` — `namespace`, `limit`, `offset`. Response:

```json
{ "documents": [ { "id": "manual-v2", "namespace": "docs",
                   "chunk_count": 37, "metadata": {} } ],
  "total": 128 }
```

`POST /v1/rag/documents/delete` — `{"document_id": ..., "namespace": ...}`.
Response: `{"document_id": ..., "chunks_removed": 37}`.

## Stored names in the Go SDK

A Go program that reads or removes the parts of a document itself takes their
names from `sdk/go`, built with the `qrdb_vector` tag, and builds none of its
own. No transport serves them. They call the functions the pipeline builds its
own names with (`pkg/rag/keys.go`).

| Function | Answer |
|---|---|
| `RAGDocumentKey(ctx, namespace, documentID)` | the key of the document's record |
| `RAGChunkKeyPrefix(ctx, namespace, documentID)` | the prefix of the keys of all of the document's chunks |
| `RAGChunkKey(ctx, namespace, documentID, chunk)` | the key of one chunk's text; chunks count from 0 |
| `RAGChunkNumber(ctx, namespace, documentID, key)` | the chunk's number read back from its key, and `false` for a key `RAGChunkKey` does not build for the document |
| `RAGChunkVectorID(namespace, documentID, chunk)` | the ID of the chunk's vector in the vector namespace |

The keys are those of the KV store of the database the document was ingested
into. In a program that uses the SDK the key functions always answer this
release's form, whatever context they are given. While a cluster is being
upgraded, until every member runs this release, the pipeline still stores
documents under the previous release's form; the functions do not build it, so
a scan with them does not find those documents. Use the RAG calls until then:
they read the form in use. Build the keys for each call and do not store them,
since the form can change with a release.

To find a document's chunks, scan `RAGChunkKeyPrefix` and keep the keys
`RAGChunkNumber` accepts; the scan can also return the document's record and
keys of other documents.

```go
stored, err := kv.Scan(ctx, sdk.RAGChunkKeyPrefix(ctx, "docs", "manual-v2"))
if err != nil {
	return err
}
for key, text := range stored {
	chunk, ok := sdk.RAGChunkNumber(ctx, "docs", "manual-v2", key)
	if !ok {
		continue // not a chunk of this document
	}
	use(chunk, text, sdk.RAGChunkVectorID("docs", "manual-v2", chunk))
}
```

## Pagination

`RAGListDocuments` is **offset-based**: `limit` and `offset`, with `total`
reporting the corpus size. `limit: 0` means no limit. Documents are listed in ID
order, so walking the pages of an unchanged namespace returns each document
once. A document record that cannot be decoded fails the list with an error that
names the document. Query results are bounded
by `top_k` and are not paginated.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| Unknown vector namespace on query | 404 | `NOT_FOUND` — `*NamespaceNotFoundError`; ingest creates the namespace on first use |
| Unknown document on delete | 404 | `NOT_FOUND` — `*RAGDocumentNotFoundError` |
| A document record or chunk text that cannot be read or decoded | 500, or the status of the cause (a sealed barrier is 503) | `INTERNAL`, or the code of the cause — `*RAGQueryError` on query and list, `*RAGDeleteError` on delete, never not-found |
| Empty document text, a document ID that is not valid UTF-8, or a chunk setting the chunker refuses | 400 | `INVALID_ARGUMENT` — `*RAGIngestError` wrapping `*rag.ChunkingError` |
| Document over `max_document_size` | 413 | `RESOURCE_EXHAUSTED` — `*RAGIngestError` wrapping `*rag.DocumentTooLargeError`, refused before chunking |
| Embedding or store failure during ingest | 500 | `INTERNAL` — `*RAGIngestError` |
| Unknown embedding provider | 404 | `NOT_FOUND` — nothing is stored |
| Service closed | 503 | `UNAVAILABLE` — `*RAGServiceClosedError` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Barrier sealed | 503 | `UNAVAILABLE` |
| No RAG service configured | 404 (route unregistered) | `UNIMPLEMENTED` |

## Scope note

This API stops at ranked results; see
[what this feature deliberately does not do](architecture.md#what-this-feature-deliberately-does-not-do).

## Versioning

RAG REST paths are under `/v1/`. Nothing here is deprecated.
