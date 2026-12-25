# Embedding Service — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

## Exported surface

`sdk/go/transport`:

```go
type EmbeddingClient interface {
	Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error)
	BatchEmbed(ctx context.Context, req *BatchEmbedRequest) (*BatchEmbedResponse, error)
	ListEmbeddingModels(ctx context.Context, provider string) (*ListEmbeddingModelsResponse, error)
}

type EmbedRequest struct {
	Texts    []string `json:"texts"`
	Model    string   `json:"model,omitempty"`
	Provider string   `json:"provider,omitempty"`
}
type EmbedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
	Model      string      `json:"model"`
	Cached     bool        `json:"cached"`
	Usage      *UsageInfo  `json:"usage,omitempty"`
}

type BatchEmbedRequest struct {
	Texts     []string `json:"texts"`
	Model     string   `json:"model,omitempty"`
	Provider  string   `json:"provider,omitempty"`
	BatchSize int      `json:"batch_size,omitempty"`
}
type BatchEmbedResponse struct {
	Embeddings [][]float32 `json:"embeddings"`
	Model      string      `json:"model"`
	Usage      *UsageInfo  `json:"usage,omitempty"`
}

type UsageInfo struct {
	PromptTokens int `json:"prompt_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

type ListEmbeddingModelsResponse struct{ Models []EmbeddingModelInfo }
type EmbeddingModelInfo struct {
	Name       string `json:"name"`
	Dimensions int    `json:"dimensions,omitempty"`
	MaxTokens  int    `json:"max_tokens,omitempty"`
}
```

Server side, `pkg/service/embedding_service.go`:

```go
type EmbeddingServicer interface {
	Embed(ctx context.Context, req *EmbedRequest) (*EmbedResponse, error)
	BatchEmbed(ctx context.Context, req *BatchEmbedRequest) (*BatchEmbedResponse, error)
	ListModels(ctx context.Context, req *ListEmbeddingModelsRequest) (*ListEmbeddingModelsResponse, error)
	RegisterProvider(name string, provider EmbeddingProvider) error
	DeregisterProvider(name string) error
	Close() error
}
```

Wired into every protocol server with `server.WithEmbedding()`.

## Invariants

- **`Embeddings` is positional**: `Embeddings[i]` is the vector for `Texts[i]`.
  `BatchEmbed` aggregates its sub-batches **in input order**, so the guarantee
  holds across the split.
- **Empty `Provider` means the configured `default_provider`; empty `Model`
  means that provider's configured model.** The response always names the model
  actually used, so a caller can record it alongside the vector.
- **A provider's reply is complete or refused.** It must hold exactly one
  non-empty vector for each text sent. A missing, repeated, negative or too
  large index, or an empty vector, fails the request; nothing of that reply is
  returned or cached.
- **Cache keys are the tenant, the provider registration, the model and the
  text.** The same text embedded under two models yields two entries; one is
  never served for the other. An empty `Model` is keyed as the provider's
  configured model, so it shares an entry with a request that names that model.
- **The cache answers a call only when it holds every text of it.** Otherwise
  all the texts go to the provider and all the results are stored.
- **`Cached` is reported on the response** so a caller can tell a cache hit from
  a provider call.
- **The cache has no TTL** and is cleared on service shutdown. It retains
  embeddings for the service lifetime.
- **`BatchEmbed`'s default batch size is 256** when `BatchSize` is unset — safe
  for most providers.
- **A provider is named, not chosen.** There is no failover: a failing provider
  fails the request. Silently substituting another model would return vectors
  incomparable with everything already stored.
- **`RegisterProvider` refuses a name that is already registered** rather than
  replacing it.
- **A provider name is not an allowlist.** `embedding.NewManager` accepts any
  `Provider` name — one of the built-ins or one an embedder registers itself
  through `RegisterProvider` — so an out-of-tree provider can be the configured
  default. A name with no provider registered under it is reported at first
  use as `*ProviderNotFoundError` naming it, which is also what a typo in a
  built-in's name gets.

## Configuration

Section `embedding`:

| Field | Type | Default | Description |
|---|---|---|---|
| `default_provider` | string | `""` | provider used when a request names none; when empty, such a request fails with `*EmbeddingProviderNotFoundError` |
| `cache_capacity` | int | `0` | max embeddings in the LRU cache; **0 disables caching** |
| `providers` | list | `[]` | configured provider endpoints |

Each entry of `providers`:

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | string | `"default"` | unique provider identifier; a duplicate fails startup |
| `base_url` | string | `https://api.openai.com/v1` | OpenAI-compatible base URL |
| `api_key` | string | `""` | bearer token; empty for unauthenticated endpoints |
| `model` | string | `text-embedding-3-small` | default embedding model name |
| `timeout` | string | `"30s"` | per-request timeout, Go duration format, truncated to whole seconds. A value that does not parse is ignored and the 30 s default applies; a value below one second truncates to 0, which the provider replaces with its own default (30 s for OpenAI) |
| `max_retries` | int | `3` | retries for transient failures (5xx, network) |

```yaml
embedding:
  default_provider: "ollama"
  cache_capacity: 10000
  providers:
    - name: "ollama"
      base_url: "http://localhost:11434/v1"
      model: "mxbai-embed-large"
      timeout: "30s"
      max_retries: 3
    - name: "openai"
      base_url: "https://api.openai.com/v1"
      api_key: "<openai-api-key>"
      model: "text-embedding-3-large"
      timeout: "60s"
      max_retries: 2
    - name: "vllm-local"
      base_url: "https://vllm.example.com/v1"
      model: "Alibaba-NLP/gte-large-en-v1.5"
      timeout: "30s"
```

`cache_capacity: 10000` is the recommended production setting; it reduces both
token usage and latency.

**`api_key` is secret material.** It is read from the file as a literal: neither
`${VAR}` expansion nor the secret-reference resolver applies to it, so the
config file must be protected as a secret.

## Error semantics

Source: the types are in `pkg/service/embedding_errors.go` and
`pkg/service/embedding_service.go`.

| Error type | Condition | Fails closed? |
|---|---|---|
| `*EmbeddingProviderNotFoundError` | the requested provider is not registered | **yes** — no substitution |
| `*EmbeddingProviderRegistrationError` | the provider name is already registered; wraps `*EmbeddingProviderAlreadyRegisteredError` | yes |
| `*EmbeddingServiceClosedError` | a call after `Close` | yes |
| `*embedding.EmptyResponseError` | the provider's reply holds no vectors; the error for an incomplete or misnumbered reply unwraps to it. The Voyage client reports an index out of range as `*embedding.VoyageInvalidIndexError` and a missing vector as `*embedding.VoyageMissingEmbeddingError` | yes — nothing is cached |
| `*EmbeddingCloseError` | `Close` could not close one or more providers; carries every provider's error | n/a — the service is closed either way |

| Condition | Behavior |
|---|---|
| Provider unreachable after `max_retries` | request fails; no partial embeddings returned |
| Provider reply incomplete or misnumbered | request fails with an internal error; nothing returned or cached |
| Missing `embedding:embed` / `embedding:list_models` | permission denied |
| No providers configured | the capability is unavailable rather than silently degraded |

## Persistence

**None.** The service is stateless apart from the in-memory LRU cache. Vectors
it produces are persisted only if a caller stores them — see
[../vectors/](../vectors/).

## Test strategy

- **Unit**: provider registry (register, deregister, duplicate-name refusal),
  cache key tupling, batch splitting and input-order aggregation, default
  provider and model resolution, `Cached` reporting.
- **Provider clients** are exercised against a stub OpenAI-compatible HTTP
  server, not a live model — the tests must not need a GPU or a network.
- **Error tests** per function, happy path plus error path.
- **Integration**: `TestEmbedding_CLI_PerProtocol`
  (`make integration-test-embeddings`) runs every CLI verb on every transport,
  on the not-configured refusal path. With a stub provider configured,
  `TestEmbedding_CLI_BatchEmbedSplitsOversize_PerProtocol` covers batch
  splitting and `TestEmbedding_CLI_IncompleteReplyRefused_PerProtocol` covers a
  short reply to an embed, a batch and a RAG ingest. `test/integration/api/embedding_rag_test.go`
  (Docker, a real Ollama sidecar) drives a configured provider end to end.

## Observability

- `UsageInfo` (`prompt_tokens`, `total_tokens`) is returned per call and is the
  input to any cost accounting.
- `Cached` distinguishes a cache hit from a provider call — the primary signal
  for whether `cache_capacity` is doing anything.
