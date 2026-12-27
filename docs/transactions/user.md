# Transactions and Batch — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Prerequisites

A reachable server, client certificates, and an unsealed barrier — the same
starting point as [../key-value/user.md](../key-value/user.md). You also need
`transaction:execute` for `tx` and `batch:execute` for `batch`.

## Which one do you want?

- You want to write several keys **only if** something is still true → **`tx`**.
- You want to write several keys **together, no condition** → **`batch`**.
- You have a CSV or JSON file of records to load → **`batch import`**.

## First run

Both `tx` and `batch` read their request from a JSON file. Keys and values are
byte strings on the wire, so they are base64 in JSON.

```bash
printf 'config/lock' | base64      # Y29uZmlnL2xvY2s=
printf 'free'        | base64      # ZnJlZQ==
printf 'held'        | base64      # aGVsZA==
```

Create the lock key so the compare has something to read:

```bash
qrdb kv put config/lock free
```

A "claim this lock only if it is free" transaction:

```bash
cat > claim.json <<'JSON'
{
  "compares":    [ { "key": "Y29uZmlnL2xvY2s=", "target": 3, "result": 0, "value": "ZnJlZQ==" } ],
  "success_ops": [ { "type": 0, "key": "Y29uZmlnL2xvY2s=", "value": "aGVsZA==" } ],
  "failure_ops": []
}
JSON
qrdb --output json tx execute --file claim.json
qrdb kv get config/lock
```

Read `succeeded` in the response. `true` means your compares held and the
success ops ran, and the last command prints `held`. `false` means someone got
there first — the command still exits 0, because that is an answer, not a
failure. Run the same file again and you get `false`, because the key now holds
`held`.

## Common tasks

**Write several keys atomically, no condition.**

```bash
echo '{"ops":[
  {"type":0,"key":"YS9i","value":"MQ=="},
  {"type":0,"key":"YS9j","value":"Mg=="}
]}' | qrdb --output json batch execute --file -
```

The response carries `revision`: the one MVCC revision every write in the batch
committed at, which is the `mod_revision` a later read of any of those keys
reports. A batch with no put or delete commits nothing and answers `0`. Every
transport returns it; [api.md](api.md) gives each one's field. The default
`table` output prints only the per-op responses, so pass `--output json` to see
`revision`.

**Load a CSV.** Pick which column is the key; by default the whole row is stored
as JSON under it. The first row names the columns; pass `--skip-header`, or that
row is also stored as a record.

```bash
qrdb batch import --file users.csv --key-field id --skip-header
```

**Store one column as the value instead of the whole row.**

```bash
qrdb batch import --file users.csv --key-field id \
     --value-mode field --value-field payload --skip-header
```

**Load into a specific database.**

```bash
qrdb --database billing batch import --file invoices.csv \
     --key-field invoice_id --skip-header
```

**Refuse a partial load.** With `--transactional`, one bad row aborts the whole
import rather than leaving you with a half-loaded dataset.

```bash
qrdb batch import --file ledger.ndjson --format ndjson \
     --key-field entry_id --transactional
```

**Pipe from another tool.**

```bash
jq -c '.[]' export.json | qrdb batch import --file - --format ndjson --key-field id
```

## Troubleshooting

**`succeeded: false` and nothing changed.** That is the compare failing. Read
back the key you compared on, decide whether to retry, and re-run. This is the
normal way a compare-and-swap loop works. A compare for a non-empty value also
fails on a key that does not exist: create the key first, as in "First run".
To require that a key is absent, compare `version` (`"target": 0`) equal to 0.

**"unable to detect format".** `auto` looks at the extension and the first
8 KB. From stdin there is no extension, and only an archive or a JSON document
of at most 8 KB is recognised — pass `--format` explicitly.

**A large import is slow, times out, or stops with a quota error.**
`batch import` sends your file as chunks of up to 3 MiB rather than one big message (no
transport accepts a message larger than `transport.max_message_bytes`, 4 MiB
by default), and every chunk needs a round trip. Raise the global `--timeout`
(10 s by default) for a big file. The server also caps one import session at
64 MiB and 16384 chunks by default (`import_session.max_session_bytes`,
`import_session.max_chunks_per_session`); a file over the cap fails with an
import session quota error. Split the file, or ask the operator to raise the
cap. A `--transactional` import must also fit one 8 MiB Raft proposal. If the
connection drops mid-upload, re-run the same `batch import` command; the
session that was in progress expires on its own (the lease TTL,
`import_session.session_ttl_seconds`, 1 hour by default) and the retry
opens a fresh one.

**Rows imported but the keys look wrong.** Check `--key-field`: it names a field
*in the record*, not a key prefix. With `--value-mode row` the entire row is
stored as JSON under that field's value.

**You wanted the records in a collection, not in KV.** There is no
collection-targeted import. Collections take one document at a time via
`qrdb collection doc insert` — see [../collections/user.md](../collections/user.md).

**Some rows failed and you need to know which.** The default output lists
each failure under `Errors:`; with `--output json` the `errors` array names
the row number, the key, and the message for each failure.
