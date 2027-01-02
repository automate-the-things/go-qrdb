# Full-Text Search — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Full-text search finds documents that *mention* a word, as opposed to
[secondary indexes](../secondary-indexes/user.md), which find records whose
field *equals* a value.

**Read this first:** FTS is reachable only from Go code that imports
`pkg/fts` directly, in a build compiled with the `qrdb_fts` tag. There is no
`qrdb fts` CLI verb and no API endpoint — see [api.md](api.md).

## Prerequisites

- Build **your own program** with the tag: `go build -tags qrdb_fts ./...`.
  Without it, a file that names `fts.NewFTSIndex` does not compile
  (`undefined: fts.NewFTSIndex`), and a file that starts with
  `//go:build qrdb_fts` is left out of the build.
- A `storage.Storage` to hold the index. The first run below uses the in-memory
  one, which is lost when the program ends.
- `fts.Available()` reports whether the program was built with the tag. It is
  the only symbol an untagged build has, so keep the code that searches in a
  file that starts with `//go:build qrdb_fts`.

You do not need a running `qrdbd`. The `fts` row of `qrdb admin capabilities`
describes the node's build, not your program's.

## First run

```go
//go:build qrdb_fts

package main

import (
	"fmt"
	"log"

	"github.com/jeremyhahn/go-qrdb/pkg/fts"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func main() {
	store := memory.NewStorage()
	defer func() { _ = store.Close() }()

	idx := fts.NewFTSIndex(store, "messages.Body")
	if err := idx.IndexDocument([]byte("messages/12345"),
		"Hey, are we still meeting tomorrow at the coffee shop?"); err != nil {
		log.Fatal(err)
	}

	keys, err := idx.Search("meeting coffee")
	if err != nil {
		log.Fatal(err)
	}
	for _, key := range keys {
		fmt.Println(string(key))
	}
}
```

```bash
go run -tags qrdb_fts .
```

It prints `messages/12345`. A search returns the keys you indexed under, not the
text: read the documents from wherever you keep them.

## Common tasks

**Find documents containing every term** — this is the default.

```go
keys, err := idx.Search("coffee morning")
// matches "Good morning! Want coffee?"
// does NOT match "Good morning!"  (no "coffee")
```

**Find documents containing any term.**

```go
keys, err := idx.SearchOr("coffee tea")
// matches "Want coffee?", "Want tea?", "Coffee or tea?"
```

**Change a document.** Index it again under the same key. The new text replaces
the old one.

```go
err := idx.IndexDocument([]byte("messages/12345"), "Lunch instead?")
```

**Take a document out of the index.**

```go
err := idx.RemoveDocument([]byte("messages/12345"))
```

**Turn on stemming**, so "runs" also matches "run". Stemming is
off by default because it is language-specific and lossy.

```go
analyzer := fts.NewAnalyzer(fts.WithStemmer(fts.SimpleStemmer{}))
idx := fts.NewFTSIndex(store, "messages.Body", fts.WithAnalyzer(analyzer))
```

`SimpleStemmer` strips common English suffixes — `running` → `runn`,
`messages` → `messag`, `quickly` → `quick` — so `running` does not match `run`,
nor `messages` match `message`. For real accuracy, implement the `Stemmer`
interface with Porter2 or a language-specific stemmer.

**Change the stop-word list.**

```go
analyzer := fts.NewAnalyzer(fts.WithStopWords([]string{"the", "and", "foo"}))
```

The list replaces the default one; it is not added to it. Pass `nil` to index
every word.

**Search CJK text.** Nothing to configure — Han, Katakana and Hiragana
characters are each indexed as their own token, so character-level search works
out of the box.

## Troubleshooting

**A search returns nothing and you are sure the word is there.** Three usual
causes: the word is a stop word and was removed at index time; you turned
stemming on (or off) *after* indexing, so the stored tokens no longer match the
query's; or the text was indexed under a different index name. Changing the
analyzer means indexing every document again — the stored tokens were produced
by the old one.

**Searching a phrase matches documents with the words scattered.** Phrase
queries do not exist. `Search("coffee shop")` is "contains coffee AND contains
shop", not "contains the phrase". Term positions are stored, but no query reads
them.

**The results are in a useless order.** There is no relevance ranking; results
are unordered. Sort them yourself on whatever your application considers
important.

**Emoji do not match.** They are treated like punctuation and are not indexed.

**A typo returns nothing.** There is no fuzzy matching or typo tolerance.

**Deleting or changing lots of documents is slow.** `RemoveDocument`, and
`IndexDocument` for a key already indexed, scan every term entry of the index.
For a bulk change, clear the whole index and index the documents you keep. An
index is every key that starts with `fts:<name>:`, and `;` is the character
after `:`:

```go
err := store.DeleteRange([]byte("fts:messages.Body:"), []byte("fts:messages.Body;"))
```

**`fts.Available()` is false, or the build says `undefined: fts.NewFTSIndex` or
`build constraints exclude all Go files`.**
Your program was built without the tag. Build it with `-tags qrdb_fts`.

**You need this over the network.** There is no transport surface;
[api.md](api.md) lists what is missing.
