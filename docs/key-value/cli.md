# Key-Value Store — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb kv`. Three top-level aliases exist for the most common
verbs: `qrdb put`, `qrdb get`, `qrdb del` are identical to their `kv`
counterparts.

## Global flags

Every verb below accepts the root persistent flags:

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--server` | string | auto-detect | Server address. A URL scheme overrides `--transport` when `--transport` is not set. |
| `--transport` | string | `unix` | `rest \| grpc \| quic \| mcp \| unix` |
| `--database` | string | server default | Database to scope data-plane commands to |
| `--ca-file` / `--cert-file` / `--key-file` | string | — | Client mTLS material |
| `--tls-server-name` | string | host of `--server` | Name sent as the TLS server name (SNI) and checked against the server certificate. Needs `--ca-file`. |
| `--output` | string | `table` | `table \| json \| yaml` |
| `--timeout` | duration | `10s` | Request timeout |
| `--log-level` | string | `info` | `trace \| debug \| info \| warn \| error` |
| `--log-file` | string | stdout | Log file path |

Every verb in this group works against a running daemon on all five network
transports. The CLI refuses `--transport embedded`; embedded use is the Go SDK.

`--transport` defaults to `unix`. Without `--server`, the CLI uses the Unix
socket `/var/run/qrdbd/qrdbd.sock`, whether or not it exists. With
`--transport grpc` and no `--server`, it uses `localhost:63003`. A URL scheme on
`--server` picks the transport when `--transport` is not given. The URL schemes are
`https://` and `http://` (REST), `grpcs://` and `grpc://` (gRPC), `quics://`
and `quic://` (QUIC), `unix://` and `mcp://`.

## Verbs that need revision history

`kv range`, `kv revision`, `kv compact`, `kv restore`, `kv get --revision` and
`kv get --at-revision` need a store that keeps revisions. A standalone node
always keeps them, and so does a database with its own Raft shard or on its
tenant's own volume. The shared store of a cluster keeps them only with
`raft.sm_type: mvcc`; the default is `pebble`, which refuses these verbs. The
other verbs work on every store.

## `qrdb kv put <key> <value>`

Store a key-value pair. Prints `OK`.

| Flag | Type | Default | Required |
|---|---|---|---|
| `--lease-id` | int | `0` (no lease) | no |
| `--revision` | bool | false | no — print the written key's version and revisions |
| `--write-mode` | string | server default | no — `sync`, `wal_durable`, or `batched`; all three write the same way |

```bash
qrdb --server https://db.example.com kv put app/config/timeout 30s
qrdb kv put session/abc --lease-id 7 --write-mode sync
qrdb kv put app/config/timeout 45s --revision
```

`--revision` prints the same metadata as `kv get --revision`: the version a
transaction's `version` compare reads, so a compare-and-set can use it
directly. See [user.md](user.md#reading-a-keys-version).

## `qrdb kv get <key>`

Retrieve a value by key. Prints the raw value.

| Flag | Type | Default | Required |
|---|---|---|---|
| `--consistency` | string | server default | no — `strong`, `linearizable`, `eventual` (alias `stale`), `follower_read` (served as `eventual` over QUIC) |
| `--revision` | bool | false | no — include MVCC revision metadata |
| `--at-revision` | int | `0` (current) | no — read at a historical revision |

```bash
qrdb kv get app/config/timeout
qrdb kv get app/config/timeout --consistency strong
qrdb kv get app/config/timeout --revision
qrdb kv get app/config/timeout --at-revision 42
```

## `qrdb kv del <key>`

Delete a key. Prints `OK`. Flags: `--write-mode` (as for `put`).

```bash
qrdb kv del app/config/timeout
```

## `qrdb kv exists <key>`

Print `true` or `false`. A missing key prints `false` and exits 0. Flags:
`--consistency`.

```bash
qrdb kv exists app/config/timeout --consistency eventual
```

## `qrdb kv list [prefix]`

List keys, one per line, optionally filtered by prefix. Flags: `--consistency`.

```bash
qrdb kv list app/
```

Reserved internal prefixes are filtered out of the result unless the requested
prefix lies inside one.

## `qrdb kv range <start> [end]`

Return key-value pairs in the half-open interval `[start, end)`. With `end`
omitted, returns the keys that begin with `start`.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--consistency` | string | server default | read consistency, as for `get` |
| `--limit` | int | unlimited | maximum keys returned |
| `--revision` | int | current | query at a specific MVCC revision |
| `--keys-only` | bool | false | omit values |
| `--count-only` | bool | false | table output prints only `Count: N` |
| `--sort-by` | string | — | `key`, `value`, `version`, `create`, `mod` |
| `--sort-order` | string | — | `asc`, `desc` |

The table columns are `KEY`, `VALUE`, `CREATE_REV`, `MOD_REV`, `VERSION`,
`LEASE_ID`.

```bash
qrdb kv range app/a app/z --limit 100 --sort-by key --sort-order asc
qrdb kv range app/ --revision 42 --keys-only
```

## `qrdb kv revision`

Print the store's current MVCC revision as an integer (`{"revision":N}` with
`--output json`). No flags.

```bash
qrdb kv revision
```

## `qrdb kv compact`

Discard the MVCC history of the database the command is scoped to (`--database`,
or the server default) at or below `--revision`. Only that database is
compacted: another database's history, and another tenant's, is untouched.
The caller must belong to the tenant that owns the database and hold
`mvcc:compact`; the system tenant is no exception.

| Flag | Type | Required |
|---|---|---|
| `--revision` | int | yes -- compaction to this store revision; must be >= 1 and not above the current revision |

```bash
qrdb --database billing kv compact --revision 10000
```

Compaction is irreversible: as-of reads, watch replays and restores of this
database below the new floor fail afterwards. Compacting to a revision the
database is already compacted to is refused (`revision ... has been
compacted`) and changes nothing.

To compact a database on a schedule instead, set its compaction policy with
`qrdb database update-compaction` ([../databases/cli.md](../databases/cli.md)).

## `qrdb kv restore`

Return a bounded set of keys to the value they held at an earlier MVCC
revision, by proposing **new** writes. A logical undo, never a Raft rewind.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--revision` | int | — | target MVCC revision (required) |
| `--prefix` | string | — | restore every key with this prefix (mutually exclusive with `--keys`) |
| `--keys` | strings | — | explicit comma-separated or repeatable key list (mutually exclusive with `--prefix`) |
| `--dry-run` | bool | false | print the plan, write nothing |
| `--force` | bool | false | overwrite keys modified since the plan was computed |

Exactly one of `--prefix` or `--keys` must be given; neither or both is
refused. One restore covers at most 10,000 keys; a larger scope is refused.

```bash
# Preview
qrdb kv restore --prefix app/config/ --revision 42 --dry-run

# Apply with compare-and-swap protection
qrdb kv restore --prefix app/config/ --revision 42

# Apply unconditionally
qrdb kv restore --keys app/a,app/b --revision 42 --force
```

**Exit codes.** When one or more keys conflict and `--force` was not set, the
command exits **non-zero** even though the request itself succeeded — a
partially applied restore reporting exit 0 reads as a complete undo. Conflicting
keys are listed in the output; re-run with `--force`, or re-run once the
conflicting writers have quiesced.

Plan output columns: `ACTION`, `KEY`, `FROM-REV`, `TO-REV`, followed by a
`Revision`, `Mode`, `Applied`, `Skipped`, `Conflicted` summary line and, when
any key conflicted, a `CONFLICTS` table in the same columns.
Actions are `revert` (value differs), `recreate` (key deleted since) and
`delete` (key added since).

## The guarded write verbs have no CLI surface

`PutIfAbsent`, `CompareAndSwap` and `CompareAndDelete` — the conditional writes
that let exactly one of several callers win a race — are **not** `qrdb kv`
subcommands. There is no `qrdb kv put-if-absent`. Neither is there a `qrdb kv`
command for `Scan` or `MovePrefix`.

The reason is what the verbs are for. Each answers a boolean — did I store,
did I swap, did I delete — and `false` is a normal outcome, not a failure. A
caller has to branch on that answer, which is a program's job rather than a
shell's: a command whose refusal is a success would have to signal it through
an exit code, and an operator pasting a one-off claim into a terminal has
nobody to hand the claim to afterwards.

They are reached through a client instead, on every transport:

- **Go SDK** — a capability interface obtained by type assertion,
  `client.KV().(transport.GuardedKVClient)`.
- **REST** — `POST /kv/put-if-absent`, `/kv/compare-and-swap`,
  `/kv/compare-and-delete`.
- **gRPC and Unix** — `PutIfAbsent`, `CompareAndSwap`, `CompareAndDelete`.
- **QUIC** — `kv.PutIfAbsent` and siblings.
- **MCP** — the tools `qrdb_put_if_absent`, `qrdb_compare_and_swap` and
  `qrdb_compare_and_delete`, which take the same `--database` scope the plain
  KV tools do and require `kv:put`, `kv:put` and `kv:delete` respectively. An
  agent driving `qrdb kv` through a shell has these as first-class tools and
  does not need a subcommand for them.

See [api.md](api.md) for the wire contract and [user.md](user.md) for when to
reach for each one.

## Parity

Every verb above is driven, on every network transport, by a row of the
table-driven `_PerProtocol` CLI tests in `test/integration`
(`kv_cli_test.go`, `kv_restore_cli_test.go`, and the batch tests for
[../transactions/cli.md](../transactions/cli.md)). A verb here without a row,
or the reverse, is a defect in whichever is behind. Run them with
`make integration-test-key-value`; the per-transport accounting is the
`key-value` row of [`test/integration/COVERAGE.md`](../../test/integration/COVERAGE.md).
The guarded verbs are outside that correspondence by the section above: they
have no command, so they have no row.
