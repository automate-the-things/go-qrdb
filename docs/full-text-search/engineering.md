# Full-Text Search — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

> **Build-tag gated: `qrdb_fts`** (`WITH_QRDB_FTS=1` in the Makefile, default
> `0`). Without the tag, `pkg/fts` is the stub in `stub.go`: `Available()`
> returns false and no other symbol below exists.

## Exported surface

`pkg/fts` — in-process only; there is no SDK, CLI or wire surface (see
[api.md](api.md)).

```go
// Availability
func Available() bool          // true only in a qrdb_fts build

// Analyzer
type Stemmer interface{ Stem(word string) string }
type Analyzer struct{ /* ... */ }
type AnalyzerOption func(*Analyzer)

func NewAnalyzer(opts ...AnalyzerOption) *Analyzer
func WithStemmer(s Stemmer) AnalyzerOption
func WithStopWords(words []string) AnalyzerOption
func (a *Analyzer) Analyze(text string) []string
func (a *Analyzer) AnalyzeWithPositions(text string) []TokenPosition

type SimpleStemmer struct{}

func (s SimpleStemmer) Stem(word string) string

// Tokenizer
type Tokenizer struct{ /* ... */ }
type TokenPosition struct {
	Token    string
	Position int // 0-based word index in the source text, stop words counted
}

func NewTokenizer() *Tokenizer
func NewTokenizerWithStopWords(words []string) *Tokenizer
func (t *Tokenizer) Tokenize(text string) []string
func (t *Tokenizer) TokenizeWithPositions(text string) []TokenPosition

// Inverted index (low level)
type InvertedIndex struct{ /* ... */ }

func NewInvertedIndex(store storage.Storage, name string, analyzer *Analyzer) *InvertedIndex
func (idx *InvertedIndex) Index(entityKey []byte, text string) error
func (idx *InvertedIndex) Remove(entityKey []byte) error
func (idx *InvertedIndex) Search(query string) ([][]byte, error)
func (idx *InvertedIndex) SearchOr(query string) ([][]byte, error)

// FTSIndex (high level, for DAO integration)
type FTSIndex struct{ /* ... */ }
type FTSOption func(*ftsConfig)

func NewFTSIndex(store storage.Storage, name string, opts ...FTSOption) *FTSIndex
func WithAnalyzer(a *Analyzer) FTSOption
func (f *FTSIndex) IndexDocument(entityKey []byte, text string) error
func (f *FTSIndex) RemoveDocument(entityKey []byte) error
func (f *FTSIndex) Search(query string) ([][]byte, error)
func (f *FTSIndex) SearchOr(query string) ([][]byte, error)
```

`NewInvertedIndex` with a nil analyzer, and `NewFTSIndex` without
`WithAnalyzer`, use `NewAnalyzer()`. `pkg/fts` reads no configuration key and no
environment variable.

Usage:

```go
// Default: no stemming
idx := fts.NewFTSIndex(store, "messages.Body")

// With stemming
analyzer := fts.NewAnalyzer(fts.WithStemmer(fts.SimpleStemmer{}))
idx = fts.NewFTSIndex(store, "messages.Body", fts.WithAnalyzer(analyzer))

_ = idx.IndexDocument([]byte("messages/12345"),
	"Hey, are we still meeting tomorrow at the coffee shop?")

keys, _ := idx.Search("meeting coffee")    // AND: both terms
keys, _ = idx.SearchOr("meeting lunch")    // OR: either term
```

## Invariants

- **Default analysis does not stem.** `NewAnalyzer()` with no options
  tokenizes, lowercases and removes English stop words. Stemming changes what is
  stored, so turning it on requires reindexing.
- **`Search` is AND, `SearchOr` is OR.** AND intersects the postings of every
  query term.
- **Indexing replaces.** `Index` first removes the entity key's previous entries.
  A text with no indexable term leaves the entity key out of the index.
- **Results are unordered.** There is no relevance score, so a caller must not
  read the slice order as ranking.
- **Tokenization rules**: a token is a run of Unicode letters and digits,
  lowercased; every other character splits, combining marks and emoji included;
  Han, Katakana and Hiragana one token per character, Hangul split into words;
  English stop words removed by default. `WithStopWords` replaces the default
  list, and a nil list removes no word.
- **Positions are stored but unused.** The value at a term key is the position
  of the term's last occurrence in the document; no search path reads it.
- **The index and the documents share one `storage.Storage`.** FTS inherits its
  store's tenant scope and barrier state rather than holding its own.
- **`Available()` is the only symbol in both builds.** Code that calls it alone
  compiles either way. Code that names any other symbol compiles only with
  `qrdb_fts`, so it belongs in a file carrying that build tag.

## Storage layout

```
fts:{indexName}:term:{token}:{entityKey}{uint32BE(len)}  ->  uint32BE(position)
fts:{indexName}:doc:{entityKey}                          ->  uint32BE(termCount)
```

The `fts:` prefix keeps FTS data from colliding with entity data and secondary
indexes in the same store. The index name is written as given, not escaped, so
a name must not contain `:`.

**Compatibility**: the key layout and the `uint32BE` encoding are the on-disk
format. Changing the analyzer configuration (stemmer, stop words) changes which
tokens are written, so it is a reindex, not a migration.

## Error semantics

`pkg/fts` exports no error. Every error a caller sees is the store's own,
returned unwrapped.

| Condition | Behavior |
|---|---|
| Built without `qrdb_fts` | `Available()` is false; the stub provides no index type |
| Storage failure during `Index` | error returned. The removal of the old entries and the write of the new ones are two batches: when the second fails, the document is in the index under neither text. Index it again |
| Storage failure during `Remove`, `Search` or `SearchOr` | error returned, no partial result |
| Empty query, or only stop words | nil result, nil error |
| `Remove` for an unindexed key | no-op |
| A term key too short to carry its entity key | the unexported `errKeyTooShort` (`fts: key too short`) internally; `Search` and `Remove` skip that key, so no caller sees it |

## Performance characteristics

- **Indexing a new entity key**: O(T), T = tokens in the document, written in one
  batch.
- **Re-indexing an entity key** costs a `Remove` first.
- **Search**: O(T × K), T = query terms, K = average postings per term. AND
  search intersects the posting sets of every query term.
- **Storage**: one entry per term-entity pair. A corpus of 100k documents with
  ~20 unique terms each yields on the order of 2M index entries.
- **`Remove` scans every term entry of the index name** — O(index entries). This
  is the sharpest cost and the reason bulk deletion and re-indexing are
  expensive. An entity key that is not indexed costs one read.

## Test strategy

- **Unit**, under the `qrdb_fts` tag, `make test-fts`: tokenizer, analyzer,
  `SimpleStemmer`, inverted index with its storage failures, and `FTSIndex` over
  the memory, file and Pebble stores (`pkg/fts/fts_test.go`).
- **Stub test**: the untagged build compiles and `Available()` reports false. It
  runs under the Makefile's default `BUILD_TAGS`, in `make test` and
  `make coverage`.
- **Coverage of the real implementation** is `make coverage-fts`: the package's
  tests with `FTS_TAGS` (`BUILD_TAGS` plus `qrdb_fts`) under `-race`, then the
  `coverratchet` check against `test/coverage-baseline-fts.txt`. The CI job
  `coverage-fts` runs it when a change touches code. `make coverage` measures
  only the stub, and the ratchet refuses to compare across tag sets, so the two
  baselines are separate. `make coverage-fts-baseline` regenerates this one.
- **Static checks**: `make vet-tags` and `make secure-analyzer` cover the tagged
  files. `make lint` does not: it runs with `LINT_TAGS`, the joined `BUILD_TAGS`,
  so `golangci-lint` sees only `stub.go`.
- **Integration**: none, because there is no CLI or transport surface to drive.
  `make integration-test-full-text-search` selects no test. The per-transport
  accounting is the `full-text-search` row of
  [test/integration/COVERAGE.md](../../test/integration/COVERAGE.md).

## Known gaps

- **No SDK, CLI or wire surface** — see [api.md](api.md). This is an export
  obligation defect, not a scope decision.
- No phrase queries (positions stored, unused), no relevance ranking, no field
  boosting, no fuzzy matching, one stop-word list per analyzer.
