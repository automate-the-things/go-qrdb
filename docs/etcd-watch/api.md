# etcd watch API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Endpoint

`etcdserverpb.Watch/Watch`, a bidirectional gRPC stream on a database's etcd listener. It needs the permission `watch:watch_prefix`. No REST, QUIC, MCP or qrdb gRPC endpoint serves it; those transports have [their own watch](../watch/api.md). One stream carries any number of watches, told apart by `watch_id`.

## WatchCreateRequest

| Field | Behaviour |
|---|---|
| `key` | Required. |
| `range_end` | Empty: the single key. `\x00`: every key at or after `key`. Otherwise the range `[key, range_end)`, which includes a prefix. |
| `start_revision` | Above 0: replays from that revision, then continues live. A revision not yet reached is accepted, and delivery starts when it is. |
| `prev_kv` | Each event carries the key's previous value. |
| `filters` | `NOPUT` drops puts, `NODELETE` drops deletes. |
| `fragment` | A revision whose events encode to more than 1.5 MiB is split over several responses, all but the last with `fragment` set. One event is never split. |
| `progress_notify` | Sends [progress notifications](#progress). |
| `watch_id` | 0: the server picks the next ID, from 1, that no live watch of the stream holds. Otherwise the ID given. |

## Responses

| Response | Header revision | Content |
|---|---|---|
| Created | The revision the watch registered at | `created` |
| Events | The events' revision | Every event of that revision, in one response or one unbroken run of fragments |
| Progress | A revision with no undelivered event of the watch at or below it | No events |
| Canceled | The current revision | `canceled`, with `compact_revision` or `cancel_reason` when the server ended the watch |

### Refused creates

A refused create is answered with `created` and `canceled` set, `watch_id` -1 and a `cancel_reason`. The stream stays open.

| `cancel_reason` | Cause |
|---|---|
| `key is required` | `key` is empty |
| `range_end must be greater than key` | `range_end` is at or below `key` and is not `\x00` |
| `mvcc: duplicate watch ID provided on the WatchStream` | A live watch of the stream holds the `watch_id` |
| `watch cannot answer progress requests` | The watch behind the listener does not support them |
| The error's text | The watch service refused the watch, for example at the `watch.max_watchers` limit |

A `start_revision` at or below the compaction floor is answered differently: `created` under the watch's ID, then `canceled` with `compact_revision` set to the floor.

### Cancellation

A `WatchCancelRequest` is answered with `canceled`, the watch's last response. The ID can then be used again. Cancelling an ID the stream does not hold is answered the same way.

The server cancels a watch when:

| Cause | Reported in |
|---|---|
| Compaction overtakes the replay | `compact_revision` |
| The database recovers from a snapshot at another revision | `compact_revision` when the watched keys have a compaction floor, else `cancel_reason` |
| The client reads too slowly and the event buffer fills | `cancel_reason` |
| The caller's tenant may no longer read, checked as each response is delivered | `cancel_reason` |

## Progress

A `WatchProgressRequest` is answered by every live watch of the stream, each with an eventless response on its own `watch_id`. A watch still replaying answers when the replay ends. A stream with no live watch gets no answer.

A `progress_notify` watch is also sent progress without asking: every 10 minutes, once when a replay from `start_revision` ends, and, checked every 10 seconds, when the revision it can vouch for has advanced.

## Stream errors

| Status | Cause |
|---|---|
| `UNAVAILABLE`, `etcdserver: no leader` | The stream was opened with etcd's require-leader metadata and the database's Raft group has no leader. Checked at open and every second after. |
| `UNAVAILABLE`, `etcd watch: no revision source` | A response needs the current revision and the listener has no MVCC service |
| `UNKNOWN`, with the read's error | The current revision could not be read |

Authorization, sealed databases and dropped databases end the stream as described in [etcd-compatibility](../etcd-compatibility/api.md#errors).
