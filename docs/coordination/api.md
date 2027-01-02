# Coordination — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright (c) 2026 Jeremy Hahn
Copyright (c) 2026 Automate The Things, LLC

This file is part of go-qrdb.

go-qrdb is dual-licensed:

1. GNU Affero General Public License v3.0 (AGPL-3.0)
   See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html

2. Commercial License
   Contact licensing@automatethethings.com for commercial licensing options.
-->

**The coordination surface is an SDK-level composition, not a wire protocol.**
It adds no endpoint, no RPC, no QUIC method, no MCP tool and no route to any
transport. Each of its five verbs is one to three calls on verbs the transports
carry, so it is available over **all six transports** without any of
them knowing it exists.

That is why the matrix below shows, per coordination verb, **which existing
wire capability it issues on each transport**. Nothing in this feature is
`MISSING` on any transport: every shipped transport implements all four
sub-client interfaces the `Coordinator` composes, and each carries a
compile-time assertion to that effect.

## Entry points

```go
// From a connected client — the usual path.
func (c *Client) Coordination() (*Coordinator, error)

// From sub-clients you composed yourself.
func NewCoordinator(
	kv transport.KVClient,
	lease transport.LeaseClient,
	txn transport.TransactionClient,
	watch transport.WatchClient,
) (*Coordinator, error)
```

```go
type CoordinationClient interface {
	AcquireLease(ctx context.Context, key string, ttl time.Duration) (Lease, error)
	CompareAndSwap(ctx context.Context, key string, expect, set []byte) (bool, error)
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, val []byte) error
	Watch(ctx context.Context, prefix string) (WatchStream, error)
}
```

Both return `*CoordinationUnsupportedError{Capability}` when a sub-client is
missing: `Coordination()` when the transport does not implement one of the
four interfaces, `NewCoordinator` when an argument is nil.

`Coordinator` is the only implementation. `CoordinationClient` exists so a
consumer can substitute a fake in its own tests.

## Capability matrix

Transports: **embedded** (in-process), **Unix socket** (the gRPC wire over a
UDS, so its methods match the gRPC column), **REST**, **gRPC**, **QUIC**,
**MCP**.

| Coordination verb | Wire capability it issues | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|---|
| `Get` | KV get | `GET /kv/{key}` | `Get` | `kv.Get` | `qrdb_get` | `Client.KV().Get` | `kv:get` |
| `Put` | KV put | `PUT /kv/{key}` | `Put` | `kv.Put` | `qrdb_put` | `Client.KV().Put` | `kv:put` |
| `CompareAndSwap` | **one transaction** | `POST /tx` | `Transaction` | `tx.Transaction` | `qrdb_tx_execute` | `Client.Transaction().ExecuteTransaction` | `transaction:execute` |
| `AcquireLease` — grant | lease grant | `POST /lease/grant` | `LeaseGrant` | `lease.Grant` | `qrdb_lease_grant` | `Client.Lease().LeaseGrant` | `lease:grant` |
| `AcquireLease` — exclusive bind | **one transaction**, put with lease attached | `POST /tx` | `Transaction` | `tx.Transaction` | `qrdb_tx_execute` | `Client.Transaction().ExecuteTransaction` | `transaction:execute` |
| `AcquireLease` — cleanup on a lost race | lease revoke | `POST /lease/revoke` | `LeaseRevoke` | `lease.Revoke` | `qrdb_lease_revoke` | `Client.Lease().LeaseRevoke` | `lease:revoke` |
| `Lease.Renew` | lease keep-alive | `POST /lease/keepalive` | `LeaseKeepAlive` | `lease.KeepAlive` | `qrdb_lease_keepalive` | `Client.Lease().LeaseKeepAlive` | `lease:keepalive` |
| `Lease.Release` | lease revoke | `POST /lease/revoke` | `LeaseRevoke` | `lease.Revoke` | `qrdb_lease_revoke` | `Client.Lease().LeaseRevoke` | `lease:revoke` |
| `Lease.Done` — liveness observer | lease time-to-live | `GET /lease/ttl` | `LeaseTimeToLive` | `lease.TimeToLive` | `qrdb_lease_ttl` | `Client.Lease().LeaseTimeToLive` | `lease:ttl` |
| `Watch` | watch a prefix | `GET /watch?key=<p>&prefix=true` | `Watch` (server-streaming, prefix field) | `watch.WatchPrefix` | `qrdb_watch` | `Client.Watch().WatchPrefix` | `watch:watch` |

**`CompareAndSwap` uses the transaction plane, not the KV guarded-write
verbs.** `POST /kv/compare-and-swap` (`kv.CompareAndSwap`) is a different
capability with different semantics; this surface does not use it. See
[../key-value/api.md](../key-value/api.md).

**The lock is a separate client.** `Client.Lock()` returns it; see
[../distributed-locks/api.md](../distributed-locks/api.md).

### Permissions a coordination consumer needs

The surface adds no permission of its own and cannot widen the caller's
credential. A consumer using the whole surface needs, at minimum:

```
kv:get  kv:put  transaction:execute
lease:grant  lease:keepalive  lease:revoke  lease:ttl
watch:watch
```

A consumer that uses only `Get`, `Put` and `CompareAndSwap` needs only
`kv:get`, `kv:put` and `transaction:execute`.

**`lease:ttl` is not optional for a lease holder.** The liveness observer calls
it on every poll. Without it the polls fail, which proves nothing about the
lease and therefore does not close `Done` early — but it removes the only path
by which a holder learns of a loss *before* its deadline, so every loss is
learned at the deadline instead. **`lease:revoke` is likewise not optional**:
without it `Release` cannot succeed and the cleanup of a lost acquisition race
leaks a grant until it expires.

## Requests and responses

The surface's own types are Go values, not wire schemas:

```go
type Event struct {
	Type      EventType   // EventPut | EventDelete
	Key       string
	Value     []byte      // the new value on a put; nil on a delete
	PrevValue []byte      // best-effort; see below
	Revision  int64       // the MVCC revision the change committed at
}
```

`EventType` is a type alias for `transport.EventType`, so the two can never
drift.

Mapping from the wire event: `Key` and `Revision` come from the event's `kv`
(its `mod_revision`); `Value` is populated on a put only; `PrevValue` comes
from `prev_kv` where present, and `prev_kv`'s key is used when the event
carried no `kv` key.

**`Coordinator.Watch` sends `WatchOptions{}`** — `start_revision` 0, `prev_kv`
false, `progress_notify` false. So there is **no replay** and `PrevValue` is
populated only if the server sends a previous value unasked. A consumer needing
either uses [../watch/api.md](../watch/api.md) directly.

For the underlying wire schemas — `LeaseInfo`, `TransactionRequest` /
`TransactionResponse`, the watch event envelope — see
[../leases/api.md](../leases/api.md), [../transactions/api.md](../transactions/api.md)
and [../watch/api.md](../watch/api.md).

## Status and error mapping

Transport-level statuses are the underlying capability's, unchanged:

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| CAS or bind precondition not met | 200, `succeeded: false` | `OK`, `succeeded: false` |
| Key not found on a get | 404 | `NOT_FOUND` |
| Lease not found (expired, revoked, never existed), on keep-alive, time-to-live or bind | 404 | `NOT_FOUND` |
| Revoke of a lease that is already gone | 200 | `OK` |
| `ttl <= 0` on grant | 400 | `INVALID_ARGUMENT` |
| Every `watch.max_watchers` slot held | 429 | `RESOURCE_EXHAUSTED` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Barrier sealed | 503 | `UNAVAILABLE` |
| Not leader, no resolver | 503 | `UNAVAILABLE` |
| Lease or watch not served by the node | 501 | `UNIMPLEMENTED` |
| Transaction of a `CompareAndSwap` or a bind on a node that keeps no revisions | 501 | `UNIMPLEMENTED` |

What the coordination layer does with them:

| Wire condition | What the caller sees |
|---|---|
| Key not found, from `Get` | `(nil, nil)` — **translated, never surfaced** |
| Precondition not met, from `CompareAndSwap` | `(false, nil)` — an outcome, not an error |
| Precondition not met, from the acquire bind | `*LeaseHeldError{Key}` (and the grant is revoked) |
| Lease not found, from the acquire bind, for the lease just granted | `*LeaseExpiredBeforeBindError{Key, TTL, Err}` — the grant expired before the bind; nothing to revoke |
| Revoke of a lease already gone, from `Release` | `nil` — the server accepts it; the binding is already gone, which is what was asked for |
| Lease not found, from `Renew`'s keep-alive | `*transport.LeaseNotFoundError`; over REST, a `*transport.RequestError` with `StatusCode` 404. `Done` closes at the observer's next poll, not from this call |
| Lease not found / expired, from a liveness poll | `Done` closes; loss is proven |
| Keep-alive accepted after the ownership deadline | `*LeaseLostError{Key}` — **not** `nil` |
| No watcher slot free | `*transport.WatcherLimitError`, from `Watch` or from `WatchStream.Err()` |
| Watch not served by the node | `*transport.CapabilityUnsupportedError`, from `Watch` on embedded and REST, from `WatchStream.Err()` on gRPC, Unix, QUIC and MCP |
| Revision compare not served by the node, from `CompareAndSwap` or the acquire bind | `*transport.CapabilityUnsupportedError`; after a refused bind the grant is revoked |
| Any other transport error | returned unchanged |

Full semantics, including which paths fail closed, are in
[engineering.md](engineering.md).

### Where the transports differ

- **Empty values.** `Get` of a present key holding an empty value returns a
  non-nil empty slice embedded and on REST and MCP, and `nil` on gRPC, Unix and
  QUIC, where
  it cannot be told from an absent key.
- **Watch over MCP is polled.** The client calls `qrdb_watch` with a one-second
  collection window, waits 500 ms and calls again from the revision after the
  last one it received. A poll that fails for a transient reason is retried
  from the same revision.
- **Keys over MCP** must be valid UTF-8 in a transaction. `CompareAndSwap` and
  `AcquireLease` on any other key return `*transport.CapabilityUnsupportedError`.

## Run-mode availability

A standalone node serves every verb on every storage backend: it composes the
MVCC engine over memory, file, pebble and objstore storage alike. A raft node
serves by its state machine:

| `raft.sm_type` of `qrdbd` | `Get`, `Put` | `CompareAndSwap`, `AcquireLease` | `Watch` |
|---|---|---|---|
| `mvcc` | yes | yes | yes |
| `pebble` (default) | yes | no | yes |
| any other | yes | no | no |

`CompareAndSwap` and the bind of `AcquireLease` compare the key's create
revision, and only the MVCC state machine keeps revisions. Every other type
refuses the transaction with `*transport.CapabilityUnsupportedError` and writes
nothing. `qrdbd` does not start on `regular`.

A raft node embedded with `sdk/go/node` runs the MVCC state machine for
`pebble` as well as for `mvcc`, so it serves every verb by default.

Discover it before you depend on it, on any transport:

| | |
|---|---|
| REST | `GET /capabilities` |
| gRPC / Unix | `Capabilities` |
| QUIC | `admin.Capabilities` |
| MCP | `qrdb_capabilities` |
| Embedded | `Client.Admin().Capabilities(ctx)` |
| CLI | `qrdb admin capabilities` |

The permission is `admin:capabilities`.

The response carries `mode` (`"standalone"` or `"raft"`) plus per-family
booleans. `kv` is always true. `lease`, `watch` and `mvcc` are false where the
state machine does not serve them, or where the operator sets `lease.enabled`,
`watch.enabled` or `mvcc.enabled` to false. Those settings change the report
only; the node still answers the calls.

**`CompareAndSwap` and `AcquireLease` need `mvcc` true.** `lease` alone is not
enough: a `qrdbd` node on `pebble` reports `lease` true and refuses the bind.

A node that does not serve leases refuses each lease call with
`*transport.CapabilityUnsupportedError` on every transport, the embedded one
included.

## Pagination

None of these verbs returns an unbounded result set. `Get` returns one value;
`CompareAndSwap` returns one boolean; `AcquireLease` returns one handle;
`Watch` is a stream with no pagination and back-pressure semantics described in
[engineering.md](engineering.md).

## Versioning and deprecation

The surface introduces no route of its own, so it has no versioning state of
its own. The routes it uses are the unversioned KV, transaction, lease and
watch paths documented in their own folders. Nothing here is deprecated.
