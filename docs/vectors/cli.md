# Vector Database — CLI

> **Status: NORMATIVE for shipped behaviour; APPROVED, not yet implemented, for the target design** ·
> Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.
>
> "Target" notes describe the vector half of the multi-model database program
> ([architecture.md](architecture.md)).

Command group: `qrdb vector`, with a `namespace` subgroup. **Present only in
builds carrying the `qrdb_vector` tag**, which `make build` includes by
default (`WITH_QRDB_VECTOR=0` removes it);
confirm with `qrdb admin capabilities`.

All verbs accept the root persistent flags documented in
[../key-value/cli.md](../key-value/cli.md#global-flags). Nearly every verb takes
`--namespace` and an optional `--shard-id`. Flags marked "required" below are
refused when missing.

**`--shard-id` selects nothing today**; **Target:** it is removed from every
verb. The root `--database` flag scopes a namespace to a database; **Target:**
the database also decides which storage holds the namespace:

```bash
qrdb --database docs-db vector namespace create --namespace docs --dimension 768
```

## Namespaces

### `qrdb vector namespace create`

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--namespace` | string | required | namespace name |
| `--dimension` | uint32 | required | vector dimensionality |
| `--distance-metric` | string | `cosine` | `cosine \| euclidean \| dot-product \| manhattan` |
| `--index-type` | string | `hnsw` | `hnsw \| flat \| ivf-flat` |
| `--shard-id` | uint64 | — | target shard |

```bash
qrdb vector namespace create --namespace docs --dimension 768
qrdb vector namespace create --namespace faces --dimension 512 \
     --distance-metric euclidean --index-type flat
```

Geometry is fixed at creation. Changing it means a new namespace.

### `qrdb vector namespace update`

Changes a namespace's index parameters and metadata in place, keeping every
vector. Each key given is merged over the stored value; a key not given keeps
its value. It has no `--shard-id`.

| Flag | Type | Meaning |
|---|---|---|
| `--namespace` | string | namespace name (required) |
| `--dimension` | uint32 | expected dimensionality; when given, must equal the namespace's |
| `--index-param` | key=value | index parameter (repeatable) |
| `--metadata` | string | JSON metadata object merged over the namespace's metadata |

```bash
qrdb vector namespace update --namespace docs \
     --index-param ef_construction=400 --index-param m=32
```

The output shows `Success`, `Requires rebuild` and `Timestamp`. A change to an
index parameter the built index depends on reports that the index needs a
rebuild.

### `qrdb vector namespace info` / `list` / `delete`

| Flag | Applies to |
|---|---|
| `--namespace` (required) | `info`, `delete` |
| `--shard-id` | all three |

`list` takes only `--shard-id`.

```bash
qrdb vector namespace list --output json
qrdb vector namespace info --namespace docs
qrdb vector namespace delete --namespace scratch
```

## Vector CRUD

### `qrdb vector upsert`

| Flag | Type | Meaning |
|---|---|---|
| `--namespace` | string | namespace name (required) |
| `--id` | string | vector ID, a uint64 given as a string (required) |
| `--vector` | string | comma-separated float values (required) |
| `--metadata` | string | JSON metadata object |
| `--shard-id` | uint64 | target shard |

```bash
qrdb vector upsert --namespace docs --id 1 \
     --vector 0.12,0.98,-0.44 --metadata '{"source":"manual.pdf","page":3}'
```

The vector's length must equal the namespace dimension. The output shows `ID`,
`Version`, `Success` and `Timestamp`.

### `qrdb vector get`

Flags: `--namespace` (required), `--id` (required), `--shard-id`,
`--consistency` (`default`, `leader`, `any`).

```bash
qrdb vector get --namespace docs --id 1 --consistency leader
```

### `qrdb vector delete`

Flags: `--namespace` (required), `--id` (required), `--shard-id`.

### `qrdb vector list`

Flags: `--namespace` (required), `--shard-id`, `--limit`, `--cursor`
(pagination cursor). A `--limit` of 0 or less returns 100; the largest page is
1000. The output ends with `Next cursor:` (when more vectors follow) and
`Total:`.

```bash
qrdb vector list --namespace docs --limit 100
qrdb vector list --namespace docs --limit 100 --cursor "$NEXT"
```

### `qrdb vector update-metadata`

Flags: `--namespace` (required), `--id` (required), `--metadata` (JSON,
required), `--shard-id`.

### `qrdb vector batch-upsert`

Flags: `--namespace` (required), `--file` (required; JSON path, `-` for
stdin), `--shard-id`.

The file is a JSON array of objects. Each object needs `id` and `vector`;
`metadata` is optional.

```json
[
  {"id": 3, "vector": [0.5, 0.5, 0.1], "metadata": {"source": "faq.md"}},
  {"id": 4, "vector": [0.2, 0.7, 0.6]}
]
```

```bash
qrdb vector batch-upsert --namespace docs --file vectors.json
```

The output shows `Success`, `InsertedCount` and `Timestamp`.

### `qrdb vector batch-delete`

Flags: `--namespace` (required), `--ids` (required; comma-separated uint64),
`--shard-id`. The output shows the deleted count and any IDs that failed.

```bash
qrdb vector batch-delete --namespace docs --ids 1,2,3
```

## Search

### `qrdb vector search` — k-NN from a query vector

| Flag | Type | Meaning |
|---|---|---|
| `--namespace` | string | namespace name (required) |
| `--vector` | string | comma-separated float query vector (required) |
| `--k` | int | number of nearest neighbours (required) |
| `--min-score` | float | maximum distance: a result farther away is dropped; 0 or less is no bound |
| `--ef-search` | int | accepted, no effect; set the namespace's `ef_search` index parameter |
| `--consistency` | string | `default \| leader \| any` |
| `--shard-id` | uint64 | target shard |

```bash
qrdb vector search --namespace docs --vector 0.1,0.2,0.3 --k 10
qrdb vector search --namespace docs --vector 0.1,0.2,0.3 --k 10 \
     --min-score 0.25
```

The table columns are `ID`, `SCORE`, `DISTANCE` and `RANK`. `SCORE` equals
`DISTANCE`: lower is closer.

### `qrdb vector search-by-id` — k-NN from an existing vector

Flags: `--namespace` (required), `--id` (required), `--k` (required),
`--consistency`, `--shard-id`.

```bash
qrdb vector search-by-id --namespace docs --id 1 --k 5
```

Use this instead of fetching a vector and passing it back to `search`. The
vector itself is not left out of the results, so ask for one more than you need.

### `qrdb vector search-metadata` — metadata filters only

Flags: `--namespace` (required), `--filters` (required; JSON filter object),
`--limit`, `--offset`, `--consistency`, `--shard-id`.

```bash
qrdb vector search-metadata --namespace docs \
     --filters '{"source":"manual.pdf"}' --limit 50 --offset 0
```

A `--limit` of 0 or less returns 100; the largest page is 1000. `Total:` counts
the results printed, not all matches.

### `qrdb vector search-hybrid` — similarity plus metadata

Flags: `--namespace` (required), `--vector` (required), `--k` (required),
`--filters` (required), `--min-score`, `--ef-search`, `--consistency`,
`--shard-id`.

```bash
qrdb vector search-hybrid --namespace docs --vector 0.1,0.2,0.3 --k 10 \
     --filters '{"source":"manual.pdf"}' --min-score 0.3
```

The filter runs over the `2k` nearest vectors, so the result can hold fewer than
`--k` although more vectors match. `--min-score` has no effect here over
the gRPC, Unix and QUIC transports, and `--ef-search` has none on any.

## Index maintenance

`rebuild-index` and `compact` wait until the work is done, then print its
handle. The progress commands show the state of that job, also from another
terminal while it runs.

### `qrdb vector rebuild-index` / `rebuild-progress`

```bash
JOB=$(qrdb vector rebuild-index --namespace docs --output json | jq -r .job_id)
qrdb vector rebuild-progress --namespace docs --job-id "$JOB"
```

`rebuild-index` flags: `--namespace` (required), `--shard-id`.
`rebuild-progress` flags: `--namespace` (required), `--job-id` (required). It
has no `--shard-id`.

### `qrdb vector compact` / `compact-progress`

```bash
OP=$(qrdb vector compact --namespace docs --output json | jq -r .operation_id)
qrdb vector compact-progress --namespace docs --operation-id "$OP"
```

`compact` flags: `--namespace` (required), `--shard-id`.
`compact-progress` flags: `--namespace` (required), `--operation-id`
(required), `--shard-id`.

### `qrdb vector index-stats`

Flags: `--namespace` (required), `--shard-id`.

```bash
qrdb vector index-stats --namespace docs --output json
```

## Parity

`test/integration/vector_cli_test.go` drives these verbs through the CLI.
