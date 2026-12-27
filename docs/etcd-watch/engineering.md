# etcd watch engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Exported surface

The code is `pkg/api/etcd/watch.go`, under the `qrdb_etcd` build tag. The server type is not exported. Two options of `etcd.NewServer` configure it:

| Option | Effect |
|---|---|
| `WithWatch` | The `service.WatchServicer` that serves the watches. Without it the Watch service is not registered. |
| `WithMVCC` | The MVCC service that supplies the current revision and reports the leader |

## Mapping to the watch hub

| etcd request | Hub call or option |
|---|---|
| No `range_end` | `Watch` on the key |
| `range_end` is the end of `key`'s prefix | `WatchPrefix` on the key |
| `range_end` is `\x00` | `WatchPrefix` on the empty prefix, with `watch.WithRange` |
| Any other `range_end` | `WatchPrefix` on the longest prefix both ends share, with `watch.WithRange` |
| `start_revision` | `watch.WithStartRevision` |
| `prev_kv` | `watch.WithPrevKV` |
| `filters` | `watch.WithFilters` with `watch.WatchFilterNoPut` or `watch.WatchFilterNoDelete` |
| `fragment` | `watch.WithFragment` |
| `progress_notify` | `watch.WithProgressNotify`, and a progress request every 10 minutes |

Every etcd watch also asks for the revision stream (`internal/watchrev`): one response per revision, and cancellation when the database recovers from a snapshot at another revision. No other transport asks for it.

## Invariants

- One lock serializes sends on a stream. A revision's fragments are sent under one hold of it.
- A watch's ID is freed under that lock just before its `Canceled` response, so a create reusing the ID is answered after it.
- A progress revision never passes an event the watch has still to deliver.
- A failed send closes the watch and ends the stream.

## Fixed limits

None of these is configurable.

| Limit | Value |
|---|---|
| Fragment size | 1.5 MiB |
| Requested progress for a `progress_notify` watch | 10 minutes |
| Hub progress check (`watch.DefaultProgressInterval`) | 10 seconds |
| Require-leader check | 1 second |

## Errors that end a watch

| Error | Reaches the client as |
|---|---|
| `watch.CompactedError` | `compact_revision` |
| `watch.ErrWatcherOverflow` | `cancel_reason` |
| `watch.ErrStartRevisionUnsupported` | `cancel_reason` |
| `watchrev.ErrRecovered` | `cancel_reason` |

`watch.WatcherLimitError` refuses a create at the `watch.max_watchers` limit.

## Configuration

The etcd watch has no keys of its own. It uses the node's `watch` section ([configuration](../12-configuration.md)):

| Key | Default | Effect |
|---|---|---|
| `watch.buffer_size` | 1024 | Responses buffered per watch before a slow client's watch is cancelled |
| `watch.max_watchers` | 0 (no limit) | Client watches open on the node at once, over every transport |

## Tests

- `test/integration/etcd_test.go` drives a running node with the upstream etcd client: ranges, `prev_kv`, replay order, filters, compaction, progress, require-leader, cancel and ID reuse, and lease expiry.
- `pkg/api/etcd/watch_upstream_client_test.go` drives the listener over gRPC with the same client: periodic progress, leader loss, fragment reassembly and the `Canceled` header revision.
- `pkg/api/etcd/watch_test.go` covers the stream itself.
