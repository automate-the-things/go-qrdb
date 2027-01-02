# Embedding Service — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Embed | `POST /v1/embeddings` | `Embed` | `embedding.Embed` | `qrdb_embed_text` | `EmbeddingClient.Embed` | `embedding:embed` |
| Batch embed | `POST /v1/embeddings/batch` | `BatchEmbed` | `embedding.BatchEmbed` | `qrdb_batch_embed` | `EmbeddingClient.BatchEmbed` | `embedding:embed` |
| List models | `GET /v1/embedding/models` | `ListEmbeddingModels` | `embedding.ListModels` | `qrdb_list_embedding_models` | `EmbeddingClient.ListEmbeddingModels` | `embedding:list_models` |

All three are present on all six transports. In `sdk/go`, `Client.Embedding()`
returns the `EmbeddingClient` of the client's transport. The embedding service
exists only in a `qrdb_vector` build with at least one provider configured. Without it, REST
registers no route, QUIC knows no such method, MCP lists no such tool, and the
gRPC methods answer `UNIMPLEMENTED`.

Embed and batch-embed share `embedding:embed` — batching is a client-side
strategy, not a distinct privilege. Listing models is separate, so enumerating a
provider's catalogue is not implied by being allowed to embed.

## Schemas

`POST /v1/embeddings` — `EmbedRequest`:

```json
{ "texts": ["the quick brown fox", "jumps over"],
  "model": "text-embedding-3-large", "provider": "openai" }
```

`model` and `provider` are optional; empty means the configured defaults.

Response — `EmbedResponse`:

```json
{ "embeddings": [[0.01, -0.22, ...], [0.05, 0.13, ...]],
  "model": "text-embedding-3-large",
  "cached": false,
  "usage": { "prompt_tokens": 12, "total_tokens": 12 } }
```

**`embeddings` is positional**: `embeddings[i]` corresponds to `texts[i]`.
`model` names the model used: the name the provider returned, or on a cache hit
the model the request resolved to. `cached` is true only when every text came
from the cache, and then `usage` is absent. The cache keys on tenant, provider,
effective model and text. The effective model is the request's `model` or else
the provider's configured default, so a request that leaves `model` unset and
one that names the default model share one cache entry.

`POST /v1/embeddings/batch` — `BatchEmbedRequest` adds `batch_size` (maximum
texts per provider call; default 256 when unset). The response has no `cached`
field. Sub-batch results are aggregated **in input order**, and `usage` is their
sum. The gRPC and QUIC message names that field `total_usage`.

`GET /v1/embedding/models` — optional `provider` query parameter. Response:

```json
{ "models": [ { "name": "text-embedding-3-large" } ] }
```

`dimensions` and `max_tokens` are present only where the provider's own model
list reports them. An OpenAI-compatible provider's `dimensions`, and its
`max_tokens`, `max_model_len` or `context_length`, are read; many providers send
none of these. The length of a vector that `POST /v1/embeddings` returns is
always the model's dimension.

MCP tools take the same argument names and return the result as JSON text with Go
field names: `Embeddings`, `Model`, `Cached`, `Usage`, `TotalUsage`, `Models`,
`Name`, `Dimensions`, `MaxTokens`, `PromptTokens`, `TotalTokens`.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| Unknown provider | 404 | `NOT_FOUND` — `*EmbeddingProviderNotFoundError`, never substituted |
| Provider unreachable, 5xx or 429 after `max_retries`; any other provider 4xx | 500 | `INTERNAL` — no partial embeddings |
| Provider reply incomplete or misnumbered: a vector missing, empty, repeated or with an index out of range | 500 | `INTERNAL` — nothing returned or cached |
| Last attempt at the provider timed out | 504 | `DEADLINE_EXCEEDED` |
| Service closed | 503 | `UNAVAILABLE` |
| Empty `texts`, embed | 400 | `INTERNAL` |
| Empty `texts`, batch embed | 400 | `OK` with no embeddings |
| Missing permission | 403 | `PERMISSION_DENIED` |
| No embedding service configured | 404 (route unregistered) | `UNIMPLEMENTED` |

QUIC answers as gRPC does, except that an unregistered method is refused as
unknown. MCP refuses empty `texts`. A failed embedding tool call over MCP carries
the error text without a status code.

There is no failover between providers. A request that names a provider gets
that provider's model or an error — silently returning a vector from a different
model would be incomparable with everything already stored.

## Pagination

Not applicable. `ListEmbeddingModels` returns every model the provider's endpoint lists;
embed calls are bounded by the `texts` the caller sent.

## Versioning

Embedding REST paths are under `/v1/`. Nothing here is deprecated.
