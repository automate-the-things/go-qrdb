# Secondary Indexes — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb index` — create, drop, query, scan and list secondary
indexes. All verbs accept the root persistent flags documented in
[../key-value/cli.md](../key-value/cli.md#global-flags), including `--database`.

Indexes declared with struct tags on an entity type are registered
automatically at DAO construction and do **not** need `index create`. This
command group is for indexes on data with no Go entity type, and for
inspection.

## Exit codes

Every verb below exits `0` on success and `1` on any error, which it prints to
stderr.

## `qrdb index create <index-name>`

Create a new secondary index. On success it prints `OK`.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--field` | string | — | field name to index; required |
| `--unique` | bool | false | enforce a uniqueness constraint |
| `--sparse` | bool | false | allow missing indexed field values |
| `--numeric` | bool | false | index values as numbers, so a range compares numbers |
| `--key-prefix` | string | empty | index only keys under this prefix; empty covers every key in the index name's namespace |

The CLI has no flag for case-insensitive matching. Set `case_insensitive` on
the REST, MCP or gRPC request, or in a struct tag (see
[api.md](api.md#schemas) and [user.md](user.md)).

The index name is database-scoped: `{database}.{entityType}.{FieldName}`.

```bash
qrdb index create qrdb.User.Email --field Email --unique
qrdb index create qrdb.Order.Status --field Status
qrdb index create qrdb.User.Nickname --field Nickname --sparse
qrdb index create qrdb.Order.Total --field Total --numeric
qrdb index create qrdb.User.Email --field Email --unique --key-prefix User/
```

Without `--numeric` an index compares its values as text, so `"10"` sorts
before `"2"`. With it, values are compared as numbers — integers and floats
in one order, `-0` equal to `0` — and a stored value that is not a number,
or is `NaN`, is not indexed. See
[architecture.md](architecture.md#numeric-indexes-and-range-plans) for the
full order.

## `qrdb index drop <index-name>`

Remove a secondary index. No flags. Dropping a name that does not exist
succeeds. On success it prints `OK`.

```bash
qrdb index drop qrdb.Order.Status
```

## `qrdb index query <index-name>`

Query an index for exact value matches. Returns the matching entity keys.

| Flag | Type | Required |
|---|---|---|
| `--value` | string | yes — exact value to search for |

An empty `--value` is refused on REST and MCP.

```bash
qrdb index query qrdb.User.Email --value alice@example.com
qrdb index query qrdb.Order.Status --value shipped --output json
```

## `qrdb index scan <index-name>`

Scan an index within a value range. Returns entries of `(value, keys)`.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--start` | string | unbounded | start of value range, inclusive |
| `--end` | string | unbounded | end of value range, exclusive |

A flag you do not pass is an open bound. A flag you pass with an empty value
(`--start ""`) counts as a bound.

```bash
qrdb index scan qrdb.Order.Total --start 100 --end 500
qrdb index scan qrdb.User.Email --start a --end b
```

The range is half-open `[start, end)`. A flag set to an empty string is a
bound; leave the flag out for an open side. The range compares bytes on a text
index and numbers on a `--numeric` one. The order entries print in is not part
of the contract: it can be text order or no order, on a numeric index too. On a
numeric index each bound must be a number (`2`, `-1.5`, `6.02e23`, `Inf`);
`NaN` or a non-number is refused. Values print in canonical form, so a
stored `1.50` is listed as `1.5`.

```bash
qrdb index scan qrdb.Order.Total --start 2          # every total >= 2, 10 included
qrdb index scan qrdb.Order.Total --start -5 --end 0 # negatives from -5
```

## `qrdb index list`

List all secondary indexes in scope. No flags.

```bash
qrdb index list
qrdb --database billing index list
```

`query`, `scan` and `list` print a table by default, or JSON or YAML with
`--output json` or `--output yaml`.

## Notes

- Querying a name that is not an index is an error, not a silent full scan.
- Creating a unique text index over records that already share a value fails,
  and nothing is created. In a cluster this needs the `index-unique-strict`
  feature, or `index-key-order-unique` when the store is not Pebble. A new
  unique `--numeric` index is created anyway: the second record of a shared
  value is left out of it.
- Compound indexes are declared in Go (`CompoundIndexRegisterer`) and have no
  CLI creation verb. A node builds none, so `index list` never shows one.

## Parity

Every verb here is driven on every network transport by `index_cli_test.go`
(`make integration-test-secondary-indexes`). Per-transport accounting: the
`secondary-indexes` row of
[`test/integration/COVERAGE.md`](../../test/integration/COVERAGE.md).
