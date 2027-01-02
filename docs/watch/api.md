# Watch — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its method matches the gRPC column. The etcd v3
listener's `Watch` is specified in [../etcd-watch/api.md](../etcd-watch/api.md).

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Watch a key | `GET /watch?key=<k>` | `Watch` (server-streaming) | `watch.Watch` | `qrdb_watch` | `Client.Watch().Watch` | `watch:watch` |
| Watch a prefix | `GET /watch?key=<p>&prefix=true` | `Watch` (server-streaming, non-empty `range_end`) | `watch.WatchPrefix` | `qrdb_watch` (`prefix: true`) | `Client.Watch().WatchPrefix` | `watch:watch` |

REST query parameters: `key` (required), `prefix=true`, `start-revision=<n>`,
`prev-kv=true`. A missing `key` or a `start-revision` that is not an integer is
answered with 400.

Key and prefix watches are one gRPC method distinguished by `range_end`, and
one MCP tool distinguished by the `prefix` argument; QUIC exposes them as two
methods. Every transport in the table checks `watch:watch` for both. gRPC, Unix
and QUIC do not read the value of `range_end`: any non-empty value makes `key` a
prefix.

`qrdb_watch` arguments:

| Argument | Default | Meaning |
|---|---|---|
| `key` | required | the key, or the prefix |
| `prefix` | false | watch every key beginning with `key` |
| `start_revision` | 0 | replay from this revision |
| `prev_kv` | false | include the previous value |
| `timeout_seconds` | 5 | how long the call collects events before it returns |

The tool answers once, with `events`, `revision` and `watch_id`. `revision` is
the highest revision the call has seen. It does not say that every event of that
revision is in `events`: one transaction can change several keys at one revision,
and the call can end between two of them. To continue without a gap, pass the
returned `revision` itself as the next `start_revision`, which is inclusive, and
drop the events you already have (same `Key` and `ModRevision` in `kv`, as the
tool spells them, and the same `type`). A next call from
`revision` plus one can skip the rest of that revision. A `revision` of 0 means
the call saw no event and no end of a replay: repeat it with the same
`start_revision`. A call without one sees only the changes made while it runs.

The SDK's MCP client turns repeated calls into a stream. It asks for the returned
`revision` plus one on each next call, so that limit applies to it, and to
`qrdb watch --transport mcp`.

## Request

`WatchOptions`:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `start_revision` | int64 | 0 | replay from this revision, then continue live (REST query parameter `start-revision`) |
| `prev_kv` | bool | false | include the previous value in each event (REST query parameter `prev-kv`) |
| `progress_notify` | bool | false | emit one eventless response after a start-revision replay completes, whose `revision` is a cursor safe to resume from: every matching event at or below its revision, all of a transaction's included, arrives before it; not accepted on REST or MCP |

REST selects the key with the `key` query parameter on `GET /watch`; adding
`prefix=true` makes `key` a prefix. It answers with Server-Sent Events.

## Response

`WatchResponse`, one per delivery. A live response carries one event; a replayed
one carries every matching event of its revision. A watch with a start revision
first receives a response with no events. In JSON, `key` and `value` are
base64:

```json
{
  "watch_id": 3,
  "revision": 4712,
  "events": [
    {
      "type": 0,
      "kv":      { "key": "YXBwL2NvbmZpZy90aW1lb3V0", "value": "MzBz", "create_revision": 12, "mod_revision": 4712, "version": 4, "lease_id": 0 },
      "prev_kv": { "key": "YXBwL2NvbmZpZy90aW1lb3V0", "value": "MTVz", "create_revision": 12, "mod_revision": 4711, "version": 3, "lease_id": 0 }
    }
  ]
}
```

`type`: `0` put · `1` delete on gRPC, QUIC and in the SDK; on REST and in the
`qrdb_watch` result it is the string `"PUT"` or `"DELETE"`.

A terminal response sets `"canceled": true` and carries `cancel_reason`. SDK
callers should not parse that string: `WatchResponse.Err()` classifies it into
`WatchCompactedError`, `WatchStartRevisionUnsupportedError`,
`WatcherLimitError`, `CapabilityUnsupportedError` (the serving node has no watch service), or
`WatchCanceledError`.

## Entity watch (service layer)

`WatchServicer.WatchEntity` and `WatchEntityType` project the same stream onto
entities. They are in-process only — no transport exposes them, which is why
they appear in no row of the capability matrix — and deliver
`WatchEntityEvent`s rather than `WatchResponse`s:

| Field | Type | Meaning |
|---|---|---|
| `EntityType` | string | the entity's type |
| `ID` | string | the entity's identifier within its type |
| `Data` | bytes | the payload after the change; nil for a delete |
| `Revision` | int64 | the MVCC revision of the change |
| `Type` | enum | `0` put · `1` delete |
| `Canceled` | bool | set on the single terminal event: the stream ended for a reason |
| `CancelReason` | string | that reason, the watcher error's message verbatim |

The terminal event names no entity — `ID`, `Data` and `Revision` are zero, and
only `EntityType` and `CancelReason` are set. **A watch that ended cleanly
delivers no terminal event at all**, so a consumer tells the two apart by what
arrived rather than by the channel's closure. As on the key-value stream, the
reason is carried verbatim so it classifies into the same typed error; a
consumer should not compare it against a literal. A stream ended because its
database was sealed or dropped also closes with no terminal event.

## Status and error mapping

| Condition | REST | gRPC / Unix | Stream behavior |
|---|---|---|---|
| Stream opened | 200 | `OK` | events follow |
| No watch service on the node (`watch.enabled: false`) | 501 | `UNIMPLEMENTED` | refused at open; the SDK error classifies to `CapabilityUnsupportedError`, except on embedded, which returns `embedded.NilServiceError` |
| Missing permission | 403 | `PERMISSION_DENIED` | refused at open |
| Barrier sealed | 503 | `UNAVAILABLE` | refused at open |
| Every `watch.max_watchers` slot held | 429 | `RESOURCE_EXHAUSTED` | refused at open; the SDK error classifies to `WatcherLimitError` |
| Start revision above current | 200 | `OK` | accepted at open; a live watch that delivers once a change reaches that revision, matching etcd's semantics for a future start revision |
| Start revision compacted away | 416 | `OUT_OF_RANGE` | refused at open; the SDK error classifies to `WatchCompactedError` |
| Store cannot replay (`raft.sm_type` is not `mvcc`) | 501 | `UNIMPLEMENTED` | refused at open; the SDK error classifies to `WatchStartRevisionUnsupportedError` |
| Compaction outruns an in-progress replay | terminal frame | `OUT_OF_RANGE` | the stream ends; reason classifies to `WatchCompactedError` |
| Consumer falls `watch.buffer_size` responses behind | terminal frame | `CANCELLED` | the stream ends with the overflow reason, which classifies to `WatchCanceledError`; on gRPC and Unix the terminal response comes before the status |
| Consumer leaves more than 256 responses waiting in the admission wrapper | terminal frame | `CANCELLED` | the stream ends with "watch consumer fell behind"; on gRPC and Unix the terminal response comes before the status |
| Database sealed or dropped, or tenant suspended, while the watch is open | terminal frame | error status | the stream ends with the refusal as its reason |
| Server closes the stream cleanly as it stops | stream closes | `OK` | no terminal response, except on QUIC, whose reason is `server shutting down` |
| Connection breaks | — | `UNAVAILABLE` | on REST, gRPC and Unix the SDK delivers a terminal response carrying the read error; on QUIC the channel closes with none; the MCP client keeps polling |

A start revision the store cannot serve is validated **before** the stream
opens, so it is answered with a status rather than in-band: the compacted-away
and cannot-replay rows above are refusals, not cancellations. A start revision
above current is not in this set — it names a revision the store has not
reached yet, not one it cannot serve, so it is accepted rather than refused.

On REST and embedded the refusal is the error `Watch` returns. On gRPC, Unix,
QUIC and MCP the SDK returns its channel before the server has answered, so the
refusal arrives as the stream's first and only response, with `canceled: true`.

A failure the server reports **after** the stream opens reaches an SDK caller as
a terminal response, except a gRPC or Unix stream that ends with `CANCELLED` or
`DEADLINE_EXCEEDED`: those clients close the channel silently. On the wire, REST
sends a last frame with `canceled` set, because its status line is already sent;
gRPC, Unix and QUIC end the stream with an error status.

Either arrival yields the same typed SDK error, so a caller writes one
`errors.As` and it holds on every transport: the open error is classified by
`ClassifyWatchError` and the terminal response by `WatchResponse.Err()`. See
[engineering.md](engineering.md) § *Error semantics*.

## Pagination

Not applicable — the result is an unbounded stream by construction, bounded by
the caller's context rather than a page size.

## Versioning

`GET /watch` is an unversioned data-plane path. Nothing here is deprecated.
