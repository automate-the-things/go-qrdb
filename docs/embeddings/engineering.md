# Embedding Service — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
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

type ListEmbeddingModelsResponse struct {
	Models []EmbeddingModelInfo `json:"models"`
}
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

`NewEmbeddingService` builds it, with the options `WithDefaultProvider` and
`WithEmbeddingCache`. It is wired into every protocol server with
`server.WithEmbedding()`. The daemon builds it only with the `qrdb_vector` tag
and at least one configured provider.

`pkg/embedding` also holds a `Manager` and clients for Voyage, Ollama and LM
Studio, which `sdk/go` re-exports. They are a library for Go programs: the
daemon does not use them, and builds every configured provider with
`embedding.NewOpenAIProvider`.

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
- **The cache key is the caller's tenant, the provider registration, the
  effective model and the text.** The effective model is the request's `Model`,
  else the provider's default, for both the lookup and the store. An empty
  `Model` and one that names the default share an entry. A provider registered
  again under the same name starts with no entries.
- **A cache hit is all or nothing.** `Cached` is true only when every text is
  cached; one miss sends every text to the provider. A hit carries no `Usage`.
  `BatchEmbed` uses the cache for each sub-batch but does not report it.
- **The cache has no TTL.** An entry stays until newer entries push it out or
  the process ends.
- **`BatchEmbed`'s default batch size is 256** when `BatchSize` is unset — safe
  for most providers.
- **A provider is named, not chosen.** There is no failover: a failing provider
  fails the request. Silently substituting another model would return vectors
  incomparable with everything already stored.
- **`RegisterProvider` refuses a name that is already registered** rather than
  replacing it.
- **A provider name is only a label.** It does not select a client type. A
  `default_provider` with no matching entry does not fail startup: the first
  request that uses it gets `*EmbeddingProviderNotFoundError`.

## Configuration

Section `embedding`:

| Field | Type | Default | Description |
|---|---|---|---|
| `default_provider` | string | `""` | provider used when a request names none; when empty, such a request fails with `*EmbeddingProviderNotFoundError` |
| `cache_capacity` | int | `0` | max embeddings in the LRU cache; **0 or less disables caching** |
| `providers` | list | `[]` | configured provider endpoints |

Each entry of `providers`:

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | string | `"default"` | unique provider identifier; a duplicate fails startup |
| `base_url` | string | `https://api.openai.com/v1` | OpenAI-compatible base URL, with or without the final `/v1`; do not end it with `/v1/` |
| `api_key` | string | `""` | bearer token; empty for unauthenticated endpoints |
| `model` | string | `text-embedding-3-small` | default embedding model name |
| `timeout` | string | `"30s"` | per-request timeout, Go duration format, truncated to whole seconds. A value that does not parse is ignored and the 30 s default applies; a value below one second truncates to 0, which the provider replaces with its own default (30 s for OpenAI) |
| `max_retries` | int | `3` | retries after the first attempt, for network errors, 5xx and 429, with a backoff from 500 ms up to 10 s. 0 or less means the default, so retries cannot be turned off |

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
| Provider unreachable, 5xx or 429 on every attempt | `*embedding.RetryExhaustedError`; no partial embeddings returned |
| Any other 4xx from the provider | `*embedding.HTTPError` at once, no retry |
| Provider returns no vectors, or an incomplete or misnumbered reply | `*embedding.EmptyResponseError`, found with `errors.As`; nothing returned or cached |
| Cache or provider cannot be built at startup | `*EmbeddingCacheError` or `*EmbeddingProviderError` (`pkg/server/lifecycle`); the daemon does not start |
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
