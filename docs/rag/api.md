# RAG — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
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
RAG service is wired (`server.WithRAG`), which requires an embedding service
and a vector service. In `sdk/go`, `Client.RAG()` returns the `RAGClient` of the
client's transport; it exists only with the `qrdb_vector` build tag.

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

`filter` narrows the search by chunk metadata. **It has no CLI flag** — it is
reachable through the SDK and this API only.

The MCP tools take `metadata` and `filter` as a string that holds a JSON object.

Response — `RAGQueryResponse`:

```json
{ "results": [
    { "chunk_text": "...", "score": 0.13,
      "document_id": "manual-v2", "chunk_index": 12,
      "metadata": { "source": "manual.pdf", "doc_id": "manual-v2",
                    "chunk_index": "12", "namespace": "docs" } } ] }
```

`score` is the distance the vector search reports. Results are ordered by it,
lowest (nearest) first, bounded by `top_k`. Its scale follows the vector
namespace's distance metric. A match whose chunk text cannot be read is left
out, so a query can return fewer than `top_k` results.

Ingest adds `doc_id`, `chunk_index` and `namespace` to each chunk's metadata.
A query finds the chunk text by `doc_id` and `chunk_index`. Do not use these
names in the request's `metadata`: the request's value replaces the added one.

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
own. No transport serves them. The pipeline uses the same functions
(`pkg/rag/keys.go`).

| Function | Answer |
|---|---|
| `RAGDocumentKey(ctx, namespace, documentID)` | the key of the document's record |
| `RAGChunkKeyPrefix(ctx, namespace, documentID)` | the prefix of the keys of all of the document's chunks |
| `RAGChunkKey(ctx, namespace, documentID, chunk)` | the key of one chunk's text; chunks count from 0 |
| `RAGChunkNumber(ctx, namespace, documentID, key)` | the chunk's number read back from its key, and `false` for a key `RAGChunkKey` does not build for the document |
| `RAGChunkVectorID(namespace, documentID, chunk)` | the ID of the chunk's vector in the vector namespace |

The keys are those of the KV store of the database the document was ingested
into. Pass the context of the call: a key function answers the form the
ingestor writes under it. Build the keys for each call and do not store them,
since the form can change when a cluster is upgraded.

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
reporting the number of documents in the namespace. `limit: 0` means no limit.
Documents come in no fixed order, so two pages can repeat or miss a document;
use `limit: 0` for a complete list. Query results are bounded
by `top_k` and are not paginated.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| Unknown vector namespace on query | 404 | `NOT_FOUND` — `*NamespaceNotFoundError`; ingest creates the namespace on first use |
| Unknown document on delete | 404 | `NOT_FOUND` — `*RAGDocumentNotFoundError` |
| Empty document text, or a chunk setting the chunker refuses | 400 | `INVALID_ARGUMENT` — `*RAGIngestError` wrapping `*rag.ChunkingError` |
| Document over `max_document_size` | 413 | `RESOURCE_EXHAUSTED` — `*RAGIngestError` wrapping `*rag.DocumentTooLargeError`, refused before chunking |
| Empty query text, or an empty namespace on ingest or query | 500 | `INTERNAL` — `*RAGQueryError` or `*RAGIngestError` wrapping `*rag.EmptyQueryError` or `*rag.InvalidNamespaceError` |
| Embedding or store failure during ingest | 500, unless the cause has a status of its own, as a provider timeout does (504) | `INTERNAL`, with the same exception (`DEADLINE_EXCEEDED`) — `*RAGIngestError` |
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
