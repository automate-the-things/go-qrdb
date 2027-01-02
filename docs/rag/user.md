# RAG — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-23
> Conflicts with this document are defects. Fix them here first.

Put documents in, get the most relevant passages back. What you do with those
passages — build a prompt, call a model, rerank — is up to you; this feature
stops at ranked results.

## Prerequisites

- An embedding provider configured on the daemon
  ([../embeddings/user.md](../embeddings/user.md)).
- A reachable server, client certificates, an unsealed barrier, and the `rag:*`
  permissions.

The first ingest into a namespace creates it, with the model's dimension and
the cosine metric. To use another metric, create the namespace first:

```bash
qrdb embedding embed "any text"             # dims: the dimension the model emits
qrdb vector namespace create --namespace docs --dimension 1024 \
     --distance-metric euclidean
```

An ingest needs one vector from the provider for every chunk. If the provider's
reply lacks one, the ingest fails and stores nothing of the document; run it
again.

## First run

```bash
qrdb rag ingest --namespace docs --id manual-v2 --text "$(cat manual.txt)"
qrdb rag query "how do I rotate the barrier key?" --namespace docs --top-k 5
```

Each result gives you the chunk text, a similarity score, which document it came
from, and where in that document it sat.

## Choosing a chunking strategy

| Strategy | Good for | Watch out for |
|---|---|---|
| `fixed` (default) | prose, unstructured text | splits mid-sentence; overlap duplicates content |
| `sentence` | anything where sentence integrity matters | chunk sizes vary; a sentence over `--chunk-size` is split mid-sentence |
| `paragraph` | essays, articles, structured docs | a paragraph over `--chunk-size` is split into fixed windows |

```bash
qrdb rag ingest --namespace docs --id essay-1 --text "$(cat essay.txt)" \
     --chunk-strategy paragraph --chunk-min-size 200
```

## Tuning

**Chunk size.** 256–512 gives better precision at more overhead; 512–1024 is a
balanced default; 1024+ means fewer vectors and lower cost but may bury the
relevant passage. For `mxbai-embed-large`, 512 characters works well; larger
models often do better at 1024.

**Overlap.** None risks missing a passage that straddles a boundary. 50
characters is the recommended default. 100+ costs storage for diminishing
returns. Sentence and paragraph chunking repeat nothing between chunks; overlap
applies only where they split an oversized sentence or paragraph.

**TopK.** 5 is fast and fine for interactive queries; 10 gives good coverage;
20+ is for exploratory search or a large context window. Retrieving more and
reranking downstream is a reasonable strategy.

**Metadata filters.** Add metadata at ingest so you can narrow at query time.
A filtered query returns the `top_k` nearest chunks that match, looking past
nearer chunks that do not. A filter that matches very few chunks of a large
namespace makes the query look at many of them; a separate namespace avoids
that cost. There is no CLI flag for filters — use the SDK or REST:

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     -X POST https://db.example.com/v1/rag/query \
     -d '{"query":"timeouts","namespace":"docs","top_k":5,
          "filter":{"source":"manual.pdf","language":"en"}}'
```

## Common tasks

**Replace a document.** Ingest the same `--id` again. The new text replaces the
whole chunk set: chunks the old version had beyond the new count are removed.

```bash
qrdb rag ingest --namespace docs --id manual-v2 --text "$(cat manual-updated.txt)"
```

**See what is in the corpus.**

```bash
qrdb rag list --namespace docs --limit 50 --output json
```

Documents come in ID order; add `--offset 50` for the next page.

**Remove a document and its vectors.**

```bash
qrdb rag delete --namespace docs --id manual-v1
```

The response says how many chunks went with it.

**Name namespaces and documents freely.** A colon has no special meaning:
document `b:c` in namespace `a` and document `c` in namespace `a:b` are two
documents.

## Troubleshooting

**Documents are gone after an upgrade.** The release that changed how documents
are stored does not read those an earlier release ingested: they are not listed
or found. In a cluster this starts when the last member runs the new release.
Ingest every document again. Until you do, the old embeddings still
take part in the search but return no text, so a query can return fewer than
`top_k` results; ingest a document with the same `--id` and chunk settings to
replace its embeddings.

**Query results are nonsense but there is no error.** Almost certainly the query
was embedded with a different model from the corpus. Vectors from different
models live in different spaces; the maths still produces numbers. Pass the same
`--provider` and `--model` you ingested with, and re-ingest the corpus if you
have changed models — there is no automatic re-embedding.

**"namespace not found" on a query.** Nothing has been ingested into that
namespace in this database yet. Check the `--namespace` and the database the
query targets match the ones you ingested into.

**Ingest failed partway and the document is half in.** Re-ingest the same
document ID; that is the recovery path.

**Retrieval misses passages you know are there.** Usually chunking: a fixed
split cut the passage in half, or the chunks are too large and the relevant
sentence is diluted. Try `--chunk-strategy sentence`, or a smaller
`--chunk-size` with a little more `--chunk-overlap`.

**Ingesting a huge document was refused.** `max_document_size` is set on the
daemon. Note that its default is `0`, meaning unlimited — if you are taking
untrusted input, it should not be left there.

**A PDF ingested as gibberish.** Ingest takes plain text; there is no format
parsing. Extract the text first.

**You want the model to answer, not just retrieve.** That is deliberately
outside this feature. Prompt assembly, reranking, fusion and generation belong
to the layer above; this API hands you ranked passages to build with.

**Queries are slow or expensive.** The query itself is one embedding call plus a
vector search. Turn on the embedding cache (`cache_capacity`) — repeated queries
then skip the provider entirely.

Test reference: `make integration-test-rag`; coverage row: `test/integration/COVERAGE.md` `[rag](../../docs/rag/)`.
