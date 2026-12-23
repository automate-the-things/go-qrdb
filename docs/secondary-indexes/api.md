# Secondary Indexes — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Create index | `POST /index/create` | `IndexCreate` | `index.Create` | `qrdb_index_create` | `Client.Index().IndexCreate` | `index:create` |
| Drop index | `POST /index/drop` | `IndexDrop` | `index.Drop` | `qrdb_index_drop` | `Client.Index().IndexDrop` | `index:drop` |
| Query (exact match) | `GET /index/query` | `IndexQuery` | `index.Query` | `qrdb_index_query` | `Client.Index().IndexQuery` | `index:query` |
| Scan (value range) | `GET /index/scan` | `IndexScan` | `index.Scan` | `qrdb_index_scan` | `Client.Index().IndexScan` | `index:scan` |
| List indexes | `GET /index/list` | `IndexList` | `index.List` | `qrdb_index_list` | `Client.Index().IndexList` | `index:list` |

Compound index **definition** has no wire capability: compound indexes are
declared in Go by implementing `index.CompoundIndexRegisterer` and are
registered when the DAO is constructed. They appear in `IndexList`. Recorded
here so the absence is not read as a missing endpoint.

The Embedded column needs an `IndexServicer` on the transport. A node's own
`Node.Client()` has one already. An embedder that builds its own transport with
`embedded.New` supplies it from the SDK alone, over the same host and shard it
gives `sdk.NewKVService`:
`embedded.WithIndexService(sdk.NewServiceIndexService(host, shardID))`
(`sdk.NewServiceIndexService` re-exports `service.NewIndexService`, and
`sdk.ServiceIndexServicer` is the interface type, `service.IndexServicer`). Without it, every embedded index
call returns `embedded.NilServiceError` naming `IndexServicer`.

## Schemas

`IndexCreate` request: index `name`, `field_name`, the flags `unique`,
`sparse`, `numeric` and `case_insensitive`, and the optional `key_prefix`, all
at the top level:

```json
{ "name": "qrdb.User.Email", "field_name": "Email",
  "unique": true, "sparse": false, "numeric": false, "case_insensitive": false,
  "key_prefix": "User/" }
```

Index names are `{database}.{entityType}.{FieldName}`.

`key_prefix` scopes the index to the keys under it: the server maintains the
index, and checks a unique constraint, only over keys that start with the
index name's namespace followed by `key_prefix`; a key outside the scope is
neither indexed nor refused. Empty (the default) covers every key in the
name's namespace. Every transport carries it (the REST and MCP `key_prefix`
field, the gRPC / Unix `IndexCreateRequest.key_prefix`, the QUIC and embedded
`transport.IndexConfig.KeyPrefix`; the CLI `qrdb index create --key-prefix`).
A DAO over `Client.KVStore` sends its entity type's prefix (`"{entityType}/"`
unless the index declares its own), so a unique index is per entity type on
the client store as on the embedded and service stores.

`numeric: true` builds the index with order-preserving numeric terms: values
compare as numbers, and a value that is not a decimal number, or is `NaN`, is
not indexed. Every transport carries the flag (the REST and MCP `numeric`
field, the gRPC / Unix `IndexCreateRequest.numeric`, the QUIC and embedded
`transport.IndexConfig.Numeric`). The order is specified in
[architecture.md](architecture.md#numeric-order).

`IndexQuery` request: `index_name`, `value`. REST takes both as query
parameters. REST and MCP refuse an empty `value`; gRPC, Unix and QUIC accept
one. Response:

```json
{ "keys": ["users/1", "users/7"] }
```

`IndexScan` request: `index_name`, `start`, `end` (half-open `[start, end)`).
Either bound may be omitted for an unbounded side; a bound sent as an empty
string is a bound, not an open side. REST takes all three as query parameters.
REST response, a map from index value to keys:

```json
{ "entries": { "shipped": ["orders/3", "orders/9"] } }
```

gRPC / Unix returns `IndexScanResponse.entries`, a list of `IndexScanEntry { value, keys }`.
The entries come in no particular order on gRPC, Unix and QUIC. The REST, MCP
and embedded SDK transports sort them by value as text, on a numeric index too.
The range decides which entries are returned, not their order; a caller that
needs numeric order sorts them itself.

On a numeric index each bound must be a decimal number (`2`, `-1.5`, `6.02e23`,
`Inf`); `NaN` or any other text is a malformed request. A bound ending in one
`0x00` byte names the value immediately after the number before it, which is
how a caller asks for an exclusive lower or an inclusive upper bound. Each
entry's `value` is the number's canonical decimal text (`1.50` → `1.5`).

`IndexList` response: `{ "names": ["qrdb.User.Email", "qrdb.Order.Status"] }`.

The MCP query, scan and list tools return the same JSON without the
`keys`, `entries` or `names` wrapper.

`IndexCreate` and `IndexDrop` return `google.protobuf.Empty` on gRPC and Unix,
an empty payload on QUIC, `{"status":"ok"}` on REST and the text `ok` from the
MCP tools.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| Index already exists on create, same owner | 200 | `OK` — idempotent; a create asking for a different value type (`numeric`) rebuilds the index from the stored records |
| Name held by another owner (a collection's index) on create or drop | 409 | `FAILED_PRECONDITION` — `index.OwnershipError`; drop a collection's index by dropping the collection |
| Unknown or dropped index on query or scan | 404 | `NOT_FOUND` — never a silent full scan; every SDK transport (REST, gRPC, Unix, QUIC, MCP, embedded) returns `transport.IndexNotFoundError` naming the index |
| Unknown or already-dropped index on drop | 200 | `OK` — idempotent |
| New index name when the shard already holds `index.max_indexes` indexes | 429 | `RESOURCE_EXHAUSTED` — `service.IndexLimitError`; drop an index to free a slot |
| Unique text index created over records that already share a value | 409 | `ALREADY_EXISTS`; nothing is created. In a cluster this needs the `index-key-order-unique` feature |
| New index name that extends another index's name by `:`, or the reverse | 409 | `ALREADY_EXISTS`, naming the other index. In a cluster this needs the `index-name-ranges` feature |
| Unique constraint violated (on the entity write) | 409 | `ALREADY_EXISTS` |
| Malformed request | 400 | `INVALID_ARGUMENT` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Barrier sealed | 503 | `UNAVAILABLE` |
| Not leader, no resolver | 503 | `UNAVAILABLE` |

## Pagination

`IndexQuery`, `IndexScan` and `IndexList` return complete result sets and are
not paginated. `IndexScan` is bounded by its `[start, end)` range, which is the
narrowing mechanism; a scan with both bounds unset returns the whole index and
should be treated as an unbounded read.

## Versioning

Index REST paths are unversioned (`/index/...`). Nothing here is deprecated.
