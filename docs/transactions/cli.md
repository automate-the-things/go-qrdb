# Transactions and Batch — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Command groups: `qrdb tx` and `qrdb batch`. Both accept the root persistent
flags documented in [../key-value/cli.md](../key-value/cli.md#global-flags).
The global `--output` flag is `table` (the default), `json` or `yaml`.

## `qrdb tx execute`

Execute a transaction from a JSON file.

| Flag | Type | Default | Required |
|---|---|---|---|
| `--file` | string | — | yes — path, or `-` for stdin |

The file is a `TransactionRequest`: `compares`, `success_ops`, `failure_ops`.
`target` and `result` are integer enums (`target`: 0 version, 1 create
revision, 2 mod revision, 3 value; `result`: 0 equal, 1 greater, 2 less,
3 not-equal). `type` on an op is 0 put, 1 get, 2 delete or 3 range; a get or range is
answered inside the transaction and needs the `mvcc` state machine and the
cluster feature `transaction-reads` ([api.md](api.md#request-schemas)).

```bash
cat > txn.json <<'JSON'
{
  "compares": [
    { "key": "Y29uZmlnL2xvY2s=", "target": 3, "result": 0, "value": "ZnJlZQ==" }
  ],
  "success_ops": [
    { "type": 0, "key": "Y29uZmlnL2xvY2s=", "value": "aGVsZA==" }
  ],
  "failure_ops": [
    { "type": 2, "key": "Y29uZmlnL2xvY2s=" }
  ]
}
JSON
qrdb tx execute --file txn.json
qrdb tx execute --file - < txn.json
```

Keys and values are base64 in JSON because they are `[]byte` on the wire.

Output carries `succeeded`, `revision` and the positional `responses`. The
default `table` output prints `Succeeded:`, `Revision:` and one
`Response[i]` line per op. `json` and `yaml` print the response as indented
JSON. Exit status is zero whether or not the compares held — a failed compare
is a result, not an error.

## `qrdb batch execute`

Execute an unconditional, atomic list of operations from a JSON file.

| Flag | Type | Default | Required |
|---|---|---|---|
| `--file` | string | — | yes — path, or `-` for stdin |

```bash
echo '{"ops":[{"type":0,"key":"YQ==","value":"MQ=="},{"type":2,"key":"Yg=="}]}' \
  | qrdb batch execute --file -
```

`--output json` (and `yaml`, which prints the same JSON) carries `revision`,
the single MVCC revision every op in the batch committed at (`0` for a batch
with no put or delete), and the positional `responses`. The default
`--output table` prints only the per-op responses, one `Response[i]` line
each, and not the revision.

## `qrdb batch import`

Import key-value records from a CSV, JSON, NDJSON, YAML or archive file into the
KV store.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--file` | string | — | path to import, `-` for stdin; required |
| `--format` | string | `auto` | `auto \| csv \| json \| ndjson \| yaml \| archive` |
| `--key-field` | string | — | field to extract as the record key; the server refuses an import without it |
| `--value-mode` | string | `row` | `field` uses `--value-field`; `row` serializes the whole row as JSON |
| `--value-field` | string | — | field name when `--value-mode=field` |
| `--skip-header` | bool | false | do not import the header row as a record (CSV only) |
| `--transactional` | bool | false | all-or-nothing: any row error rolls back the entire import |

`auto` infers the format from the file extension and the first 8 KB of content.
With `--file -` there is no file name, so only the content is used. Content
alone identifies an archive, or a JSON document of at most 8 KB; for anything
else from stdin pass `--format`.

The first CSV row always names the fields. Without `--skip-header` that row is
also imported as a record of its own.

Imports always land in the raw KV keyspace — there is no collection-targeted
import. Use the global `--database` flag to scope the import to a named
database; `/batch` is a data-plane endpoint, so the globally scoped connection
already carries that database context on every request.

**Size limits.** `qrdb batch import` drives a chunked import session underneath
(`ImportBegin`, as many `ImportAppend` calls as the file needs, `ImportCommit`).
It splits the file into chunks of 3 MiB (slightly less over `mcp`, which
carries them as base64), so no single call exceeds the
transport's pre-auth message cap (`transport.max_message_bytes`, default
4 MiB). The session itself is
bounded by the server's `import_session` settings: 64 MiB of staged bytes and
16384 chunks per session by default. A larger file fails with an import
session quota error. A `--transactional` import must also fit one Raft
proposal of 8 MiB. See [engineering.md](engineering.md#configuration). Each
chunk is a round trip, so raise the global `--timeout` (10 s by default) for a
large file.

```bash
qrdb batch import --file data.csv --key-field id --value-mode row --skip-header
qrdb batch import --file - --format ndjson --key-field id \
     --value-mode field --value-field payload
qrdb --database billing batch import --file invoices.csv \
     --key-field invoice_id --skip-header --transactional
```

Output lists `Total:`, `Succeeded:` and `Failed:`, then each failed row under
`Errors:`. `--output json` or `yaml` prints the `ImportResult` instead.

## `qrdb batch import-formats`

List the supported import file formats. No flags. The list is compiled into the
CLI; the command makes no server call.

```bash
qrdb batch import-formats
```

## Parity

`qrdb tx execute` is driven on every network transport by `tx_cli_test.go`
(`make integration-test-transactions`); the `qrdb batch` verbs are driven by
`batch_cli_test.go` and `batch_import_cli_test.go`, which
`test/integration/features.mk` selects under `make integration-test-key-value`.
Per-transport accounting: the `transactions` row of
[`test/integration/COVERAGE.md`](../../test/integration/COVERAGE.md).
