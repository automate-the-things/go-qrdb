# Key-Value Store — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Six transports, one capability set. The gRPC service is `qrdb.v1.QRDBService`;
the **Unix socket transport serves the same gRPC wire over a UDS**, so its
method names are identical to the gRPC column throughout. Embedded is a direct
Go call on the SDK client.

## Capability matrix

| Capability | REST | gRPC / Unix (`qrdb.v1.QRDBService/`) | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Put | `PUT /kv/{key}` | `Put` | `kv.Put` | `qrdb_put` | `Client.KV().Put` | `kv:put` |
| Get | `GET /kv/{key}` | `Get` | `kv.Get` | `qrdb_get` | `Client.KV().Get` | `kv:get` |
| Delete | `DELETE /kv/{key}` | `Delete` | `kv.Delete` | `qrdb_delete` | `Client.KV().Delete` | `kv:delete` |
| List keys | `GET /kv?prefix=` | `List` | `kv.List` | `qrdb_list` | `Client.KV().List` | `kv:list` |
| Scan (keys + values) | `GET /kv/scan?prefix=` | `Scan` | `kv.Scan` | `qrdb_scan` | `Client.KV().Scan` | `kv:range` |
| Exists | derived — client-side `Get` | derived | derived | derived | `Client.KV().Exists` | `kv:exists` |
| Put if absent | `POST /kv/put-if-absent` | `PutIfAbsent` | `kv.PutIfAbsent` | `qrdb_put_if_absent` | `Client.KV().(GuardedKVClient).PutIfAbsent` | `kv:put` |
| Compare and delete | `POST /kv/compare-and-delete` | `CompareAndDelete` | `kv.CompareAndDelete` | `qrdb_compare_and_delete` | `Client.KV().(GuardedKVClient).CompareAndDelete` | `kv:delete` |
| Compare and swap | `POST /kv/compare-and-swap` | `CompareAndSwap` | `kv.CompareAndSwap` | `qrdb_compare_and_swap` | `Client.KV().(GuardedKVClient).CompareAndSwap` | `kv:put` |
| Put with lease | `PUT /kv/{key}?lease-id=N` | `PutWithLease` | `mvcc.PutWithLease` | `qrdb_mvcc_put_with_lease` | `Client.MVCC().PutWithLease` | `mvcc:put_with_lease` |
| Get with revision metadata | `GET /kv/{key}?revision=true` | `GetRevision` | `mvcc.GetRevision` | `qrdb_mvcc_get_revision` | `Client.MVCC().GetRevision` | `mvcc:get_revision` |
| Get at revision | `GET /kv/{key}?at-revision=N` | `GetAtRevision` | `mvcc.GetAtRevision` | `qrdb_mvcc_get_at_revision` | `Client.MVCC().GetAtRevision` | `mvcc:get_at_revision` |
| Range | `GET /kv/range` | `Range` | `mvcc.Range` | `qrdb_mvcc_range` | `Client.MVCC().Range` | `kv:range` / `mvcc:range` |
| Current revision | `GET /kv/revision` | `CurrentRevision` | `mvcc.CurrentRevision` | `qrdb_mvcc_current_revision` | `Client.MVCC().CurrentRevision` | `mvcc:current_revision` |
| Compact (this database's history) | `POST /kv/compact` | `Compact` | `mvcc.Compact` | `qrdb_mvcc_compact` | `Client.MVCC().Compact` | `mvcc:compact` (`ScopeSelfStrict`) |
| Restore to revision | `POST /kv/restore` | `RestoreToRevision` | `mvcc.RestoreToRevision` | `qrdb_mvcc_restore_to_revision` | `Client.MVCC().RestoreToRevision` | `mvcc:restore` |
| Move prefix ([SQLite VFS publish](../sqlite-vfs/api.md#the-prefix-move)) | `POST /kv/move-prefix` | `MovePrefix` | `mvcc.MovePrefix` | `qrdb_mvcc_move_prefix` | `Client.MVCC().MovePrefix` | `mvcc:move_prefix` |
| Node-keyspace compaction policy (platform) | `GET` / `PUT /admin/node-compaction` | `GetNodeCompaction` / `SetNodeCompaction` | `admin.GetNodeCompaction` / `admin.SetNodeCompaction` | `qrdb_node_compaction` / `qrdb_update_node_compaction` | `Client.Admin().NodeCompaction` / `SetNodeCompaction` | `admin:node_compaction` (`ScopeCross`) |

**Each transport decides the permission, before the service.** The `scp`
permission in the matrix is checked by the transport's authorize step -- the
REST route table, the gRPC/Unix method option, the QUIC and MCP handler
registrations, the embedded transport's operation map -- and a caller that
lacks it is refused with the transport's typed denial (403 /
`PERMISSION_DENIED`, QUIC `StatusPermissionDenied`, MCP `-32003`, embedded
`auth.ErrUnauthorized`). The KV service is never reached, so a refused read is
never answered as an empty result. Listing returns keys only and needs
`kv:list`; every read that returns values -- `Get`, `Scan`, `Range` -- needs
its own permission.

**The node-keyspace policy is the platform's.** It governs the keys outside
every database namespace, so no tenant may read or set it: the permission is
`ScopeCross`, and a caller bound to any tenant but the system tenant is
refused (403 / `PERMISSION_DENIED`) on every transport, the embedded one
included. The body, both ways, is `{"compaction": {"mode": "revision",
"retainRevisions": 100000}}` -- the database policy's shape -- and an absent
`compaction` is no policy (in a request, it turns the policy off). A `PUT`
answers with the policy now in force.

**Put with lease on a state machine without revision history.** On the default
`pebble` state machine the lease is attached and the value stored, but there is
no revision to report: every transport answers with `create_revision` and
`mod_revision` `0` and `version` `1`. See
[../leases/api.md](../leases/api.md).

### Compaction policy types in the Go SDK

An embedder that calls the admin service in its own process builds the policy
from names in `github.com/jeremyhahn/go-qrdb/sdk/go`:

| Name | What it is |
|---|---|
| `sdk.CompactionPolicy` | The policy: `Mode`, `RetainRevisions` (`int64`) and `RetainPeriod` (a Go duration as a string) |
| `sdk.CompactionMode` | The type of `Mode` |
| `sdk.CompactionOff` | `"off"`. No scheduled compaction. An empty mode means the same. Takes no retention field |
| `sdk.CompactionRevision` | `"revision"`. Keeps the last `RetainRevisions` revisions, at least 1. Takes no `RetainPeriod` |
| `sdk.CompactionPeriod` | `"period"`. Keeps the history of the last `RetainPeriod`. Takes no `RetainRevisions` |
| `sdk.CompactionMinRetainPeriod` | The shortest `RetainPeriod` accepted: one second |
| `sdk.CompactionInvalidPolicyError` | The error for a policy that breaks these rules. `Reason` says which one |

`AdminServicer.SetNodeCompaction` takes a `*sdk.CompactionPolicy` and
`AdminServicer.NodeCompaction` returns one. With a running `node.Node` from
`sdk/go/node`:

```go
admin := n.AdminService() // nil until the node has admitted its services
if admin == nil {
	return errors.New("node is not ready")
}

policy := &sdk.CompactionPolicy{
	Mode:         sdk.CompactionPeriod,
	RetainPeriod: "72h",
}
err := admin.SetNodeCompaction(ctx, policy)
var invalid *sdk.CompactionInvalidPolicyError
if errors.As(err, &invalid) {
	return fmt.Errorf("fix the policy: %s", invalid.Reason)
}
return err
```

- A nil policy, or one whose mode is `CompactionOff`, removes the policy.
  `NodeCompaction` then returns nil.
- `SetNodeCompaction` checks the policy before it proposes anything. Call
  `policy.Validate()` to make the same check yourself.
- `policy.Enabled()` reports whether a policy is valid and compacts anything.
  `policy.RetainDuration()` gives the parsed `RetainPeriod`.
  `policy.Normalized()` returns nil for an off policy and a copy for any other.
- These two methods check the tenant on the context, not the permission. A
  context bound to a tenant other than the system tenant is refused; a context
  with no tenant counts as the system tenant. The permission is checked by a
  transport, so an embedder that exposes these calls to its own users must
  authorize them first.
- A node whose shared store keeps no revision history, or that runs no compaction
  scheduler, answers
  `service: node-keyspace compaction is not available on this node`.

`Client.Admin()` uses a different type for the same policy:
`transport.DatabaseCompactionConfig`, from
`github.com/jeremyhahn/go-qrdb/sdk/go/transport`. Its fields have the same
names, and `Mode` is a plain string. Its `SetNodeCompaction` also returns the
policy now in force.

## The guarded write verbs

`PutIfAbsent`, `CompareAndDelete` and `CompareAndSwap` are conditional writes
whose condition is evaluated **inside the state machine**, so they arbitrate a
cross-process race in one round trip rather than a read followed by a write a
second writer can slip between. `PutIfAbsent` is the acquire half of a claim,
`CompareAndDelete` its release half — an unguarded delete can un-decide what a
guarded create decided — and `CompareAndSwap` the edit between them. A swap
leaves an absent key absent: a swap is not a create.

They take **no write mode**. A conditional write must be linearizable to mean
anything, so it is always synchronous; a relaxed-durability guarded write would
be a guarantee it cannot keep.

They live on a **capability sub-interface**, `transport.GuardedKVClient`, not on
`KVClient`, and a consumer detects them by type assertion:

```go
if gv, ok := client.KV().(transport.GuardedKVClient); ok {
    stored, err := gv.PutIfAbsent(ctx, "claim", []byte("acme"))
}
```

The separation is deliberate. A transport can only offer these once its wire
contract carries them, and a transport that answered the assertion while
emulating a guarded write with a read and a write would be strictly worse than
one that declined it — the consumer would build a distributed lock on top of
something that never arbitrated anything. **Every transport listed in the matrix
above carries them natively**, MCP included: its three tools each make one
call to the atomic service method, with no tool call before and no fallback
after.

The capability contract also holds across a **version skew**. A client that has
the verbs talking to a server that does not gets
`transport.CapabilityUnsupportedError` — an older gRPC or unix server answers
`UNIMPLEMENTED`, an older QUIC server's dispatch answers its Unimplemented
status, an older REST server answers 404/405 on the absent route, and an older
MCP server has no such tool to call, all of which the SDK reconstitutes into the
same typed refusal. A consumer can therefore degrade instead of retrying a call
that can never succeed.

A refused guard is a **200 / `OK`** carrying `stored`, `deleted` or `swapped`
set to false — on MCP, a successful tool result whose text is the same
single-field JSON object, `{"stored": false}`. Losing the race is the normal
outcome of a claim, not an error: a caller told the call "failed" would retry
the one thing that can never succeed.

On MCP the three tools take the key as a plain string and every value —
`value`, `expected`, `next` — base64-encoded (RFC 4648), matching `qrdb_put`
and the REST bodies. An absent value argument is the empty value rather than an
error: a guard compares bytes, and the empty value must not be the one value a
claim can never be released from. Each tool requires the permission of the
write it performs — `kv:put` for `qrdb_put_if_absent` and
`qrdb_compare_and_swap`, `kv:delete` for `qrdb_compare_and_delete` — so no
separate grant is needed to reach the guarded plane over MCP.

Request and response bodies on REST carry values as base64 JSON `[]byte`, not
as JSON strings. A guard compares bytes, and a value that did not survive a
UTF-8 round trip would make `CompareAndDelete` refuse a release that should
have succeeded — a lock that can be taken and never let go.

The REST bodies are **bounded twice**, and the split is deliberate: one number
cannot be both conservative enough never to reject a legal request and tight
enough to bound memory, so neither number is asked to be both.

- A coarse guard on the **encoded** body. It answers the memory question only —
  nothing unbounded is ever read — and models nothing about how any field
  encodes.
- The precise limit on the **decoded** content, applied after decoding where
  the sizes are known exactly: the key plus every value **summed**, never
  budgeted per field, against a ceiling computed from that verb's own command
  framing.

Both refusals are a 413 that names its limit.

Both derive from the only limit the system actually enforces on one of these
requests: a guarded verb becomes exactly **one Raft log entry**, which is
capped at the Raft entry size limit. A request larger than that cannot be
proposed no matter what a transport accepts, so admitting it buys nothing.

The decoded ceiling is **per verb**, computed from that verb's own command
framing — `PutIfAbsent` and `CompareAndDelete` frame their command in 3 bytes,
`CompareAndSwap` in 7 because it length-prefixes `expected` so `next` can
follow. One shared ceiling with a safety margin would refuse, on the verbs with
less framing, requests their encoders accept and every other transport carries.

Summing is the load-bearing part. `CompareAndSwap` carries two values, and
giving each its own budget multiplies the ceiling by the field count — a caller
could then claim several times the memory the limit appears to allow.

The key is bounded separately at **65535 bytes**, which is not a policy choice:
the command encoding frames a key with a two-byte length prefix, so a longer key
cannot be encoded on any transport. REST reports it at the edge as a 413 naming
the key; the other transports fail at encode time.

Two parse refusals, both 400, both closing a path where malformed input would
have performed a write and reported success:

- A body carrying **more than one top-level JSON value**. A JSON decoder stops
  at the end of the first value and leaves the rest unread, so `{...}{...}`
  would otherwise perform the first operation and report success.
- A body carrying an **unknown member**. A misspelled `value` would otherwise
  decode as absent, and `PutIfAbsent` would store an empty value and report
  success; a misspelled `expected` would make the guard compare against nothing.
  A typo must not become a mutation.

The other transports do not need an equivalent: gRPC and unix bound the
complete protobuf message far above the entry ceiling, so the entry ceiling is
the operative limit there too and the set of guarded requests that succeed is
the same on every transport. REST refuses an oversized one at the edge rather
than at the state machine, which is the one visible difference.

**`Exists` has no wire operation on any network transport.** The REST, gRPC,
QUIC and MCP transports each derive it from `Get` client side. This is
deliberate — a boolean is exactly the information `Get` already carries — and
the `kv:exists` permission is still checked.

## Move prefix

`MovePrefix` moves every key under a source prefix to a destination prefix as
one atomic transaction. It needs the `mvcc:move_prefix` permission and an MVCC
state machine.

The request carries `src` and `dst` (the two prefixes), `expected_keys` (the
number of keys the caller expects under `src`), and the transaction `ops` and
`compares` that perform the move. On REST the body is JSON and every byte field
is base64:

- `src`, `dst`, `expected_keys`
- `ops[]`: `type`, `key`, `value`, `range_end`, `lease_id`
- `compares[]`: `key`, `target`, `result`, `value`, `version`,
  `create_revision`, `mod_revision`

The response is `{"revision": N}`, the revision of the move.

| Condition | REST | gRPC / Unix | Error |
|---|---|---|---|
| Malformed request | 400 | `INVALID_ARGUMENT` | `PrefixMoveInvalidError` |
| Key count differs from `expected_keys` | 409 | `ALREADY_EXISTS` | `service.CommandConflictError` |
| A compare did not hold | 409 | `ABORTED` | `service.WriteGuardRefusedError` |
| State machine cannot move a prefix | 501 | `UNIMPLEMENTED` | `PrefixMoveUnsupportedError` |

## Authentication and scoping

- **Authentication is mTLS.** The tenant is derived from the authenticated
  client identity; a client-supplied tenant is never honoured.
- **Database scope** travels in `X-QRDB-Database` on REST, the
  `x-qrdb-database` metadata value on gRPC and Unix, and the equivalent frame
  field on QUIC/MCP. Absent, the server's default database (`system`) is used.
- **Consistency** and **write mode** are selected per request, as below. An
  unknown value on REST is a 400.

## Consistency and write mode per transport

Read consistency and write durability are selectable on every transport for
the KV, MVCC, and time-series read/write operations. The wire contract uses an
**unspecified** default: when a client omits the field the server applies its
default (linearizable reads / sync writes).

| Transport | Consistency (reads) | Write mode (writes) |
|-----------|--------------------|---------------------|
| **gRPC / Unix** | `ConsistencyLevel` enum on the request (`CONSISTENCY_LEVEL_STRONG/LINEARIZABLE/EVENTUAL`; `UNSPECIFIED`=default) | `WriteMode` enum (`WRITE_MODE_SYNC/WAL_DURABLE/BATCHED`) |
| **QUIC** | Same protobuf request enums as gRPC | Same |
| **REST** | `?consistency=` query param, any wire name in [engineering.md](engineering.md#consistency-levels--pkgconsistency) | `?write_mode=sync\|wal_durable\|batched` query param |
| **MCP** | optional `consistency` tool argument, any wire name in [engineering.md](engineering.md#consistency-levels--pkgconsistency) | optional `write_mode` tool argument |
| **Embedded / SDK** | `transport.WithConsistency(level)` (`ConsistencyStrong/Linearizable/Eventual/Follower`) / `WithAllowStale()` read option | `transport.WithWriteMode(mode)` write option |
| **Time-series** | `Consistency` field on the TS request structs (SDK) / `consistency` arg/param/enum on each transport | n/a (writes go through Raft proposal) |

Every write mode is accepted and all three have the same effect. On a cluster the
write is proposed through Raft and acknowledged after it is committed and
applied; a standalone node acknowledges it after its own storage commit. See
[engineering.md](engineering.md#write-durability--pkgwritemode).

The gRPC, Unix and QUIC `ConsistencyLevel` enum has no value for `lease_read` or
`follower_read`. For KV and MVCC reads, only REST and MCP accept `lease_read`.

### Follower reads per transport

What the Go SDK does when you pass
`transport.WithConsistency(transport.ConsistencyFollower)`:

| Transport | How the level travels | Read you get |
|---|---|---|
| Embedded | a Go value | follower read |
| REST | `?consistency=follower_read` | follower read |
| MCP | `consistency` argument `follower_read` | follower read |
| gRPC, Unix | `EVENTUAL` in the request and `x-qrdb-consistency: follower_read` in the metadata | follower read |
| QUIC | `EVENTUAL` in the request | **eventual read**, with no error |

A gRPC or Unix client written without the SDK sets the same metadata key. A
request whose own level is `STRONG` or `LINEARIZABLE` keeps that level whatever
the metadata says.

The table covers KV and MVCC reads. Two groups differ:

- **Time-series over QUIC.** With `Consistency: "follower_read"`, `TSQuery` and
  `TSAggregate` send no level, so the server answers with its default
  linearizable read. `TSRichQuery` and `TSListMetrics` get a follower read. On
  gRPC and Unix all four get a follower read.
- **Vector reads.** The gRPC, Unix and QUIC clients send `ConsistencyFollower`
  as `EVENTUAL`, and the server does an eventual read.

## Request and response schemas

`MVCCKeyValue` (the shape returned by every revision-aware read; on REST
`key` and `value` are base64):

```json
{
  "key": "YXBwL2NvbmZpZy90aW1lb3V0",
  "value": "MzBz",
  "create_revision": 12,
  "mod_revision": 47,
  "version": 3,
  "lease_id": 0
}
```

`RangeOptions` fields, mirrored across transports: `limit`, `revision`,
`keys_only`, `count_only`, `sort_target`
(`key|value|version|create_revision|mod_revision`), `sort_order`
(`ascend|descend`). On REST they are the query parameters `start`, `end`,
`limit`, `revision`, `keys-only`, `count-only`, `sort-target`, `sort-order`
and `consistency`. `start` is required; a missing `start` is a 400. With `end`
absent, REST returns the single key `start`. Range is the only unbounded
result set in this feature and `limit` is how it is paginated; a range
without a limit returns everything in `[start, end)`. The REST response is
`{"kvs": [...], "count": N, "revision": N}`.

`RestoreRevisionRequest`: `revision`, and exactly one of `prefix` or `keys`,
plus `dry_run` and `force`. On REST `prefix` and `keys` are base64. The
response carries the plan entries in `changes` (`action`, `key`,
`from_revision`, `to_revision`, `value_bytes`), the same entries for conflicts
in `conflicts`, and the counts `applied`, `skipped` and `conflicted`. An
`action` is `revert`, `recreate` or `delete`.

`POST /kv/compact` takes `{"revision": N}` and answers `{"status": "ok"}`.
`GET /kv/revision` answers `{"revision": N}`.

## Status and error mapping

| Condition | REST | gRPC / Unix | Notes |
|---|---|---|---|
| Success | 200; 204 for `DELETE` of a key and for `PUT` without `lease-id` | `OK` | |
| Key not found | 404 | `NOT_FOUND` | distinct from an empty value. QUIC answers `StatusNotFound`; the SDK reconstitutes `transport.KeyNotFoundError` from the status, never from the message |
| Bad parameter (`at-revision` unparseable) | 400 | `INVALID_ARGUMENT` | REST does not reject an unknown sort value: an unknown `sort-target` falls back to `key` and an unknown `sort-order` to no ordering |
| Revision above current | 400 | `INVALID_ARGUMENT` | fails closed, never approximated |
| Revision at or below the database's compaction floor | 416 | `OUT_OF_RANGE` | `service.RevisionCompactedError`; fails closed, never approximated. QUIC answers `StatusOutOfRange` and MCP `OUT_OF_RANGE`; every SDK transport's `GetAtRevision` reconstitutes the refusal as `transport.RevisionCompactedError` carrying the revision asked for, from the status, never from the message, so a caller can tell it from a transient failure. |
| `Compact` to a revision below 1, or above the current revision | 400 | `INVALID_ARGUMENT` | `service.CompactRevisionInvalidError`, `service.CompactRevisionFutureError` |
| `Compact` to a revision the database is already compacted to | 416 | `OUT_OF_RANGE` | `service.RevisionCompactedError`; nothing changes |
| `Compact` on a server with no database scope (raw service) | 422 | `FAILED_PRECONDITION` | `service.CompactScopeRequiredError`; there is no store-wide compaction |
| `Compact` before every replica of the group supports per-database compaction | 503 | `UNAVAILABLE` | `feature.NotActiveError` naming `prefix-compaction`; nothing proposed, and a retry succeeds once the feature is active. |
| `SetNodeCompaction` with an invalid policy | 400 | `INVALID_ARGUMENT` | `compaction.InvalidPolicyError` |
| `SetNodeCompaction` before every replica of the shared store supports the compaction-state command | 503 | `UNAVAILABLE` | `feature.NotActiveError` naming `prefix-compaction` |
| `NodeCompaction` / `SetNodeCompaction` on a node whose shared store keeps no MVCC history | 422 | `FAILED_PRECONDITION` | `service.NodeCompactionUnavailableError` |
| `NodeCompaction` / `SetNodeCompaction` by a caller of any tenant but the system tenant | 403 | `PERMISSION_DENIED` | the `ScopeCross` refusal; in process, `tenant.CrossTenantDeniedError` |
| Non-MVCC state machine asked for an MVCC operation | 501 | `UNIMPLEMENTED` | `service.MVCCBackendRequiredError`, whose message says to configure `raft.sm_type: mvcc` |
| `PUT /kv/{key}` body over the Raft entry ceiling | 413 | — | REST only |
| Guarded request body over the endpoint's encoded byte bound | 413 | — | REST only; the coarse pre-decode guard |
| Guarded request key and values, SUMMED, over what one proposal can carry | 413 | — | REST only; the precise limit, derived from the Raft entry ceiling |
| Guarded request key over what the command encoding can frame (65535 bytes) | 413 | `INVALID_ARGUMENT` | the key length prefix is two bytes; REST reports it at the edge, the other transports at encode time |
| Guarded request body carrying data after the first JSON value | 400 | — | REST only; refused rather than silently truncated |
| State machine has no handler for the operation's opcode, or was built without the subsystem (no lessor, no time-series store, create/mod-revision compares on a non-MVCC backend) | 501 | `UNIMPLEMENTED` | `service.CapabilityUnsupportedError`. QUIC answers `StatusUnimplemented`; every SDK transport reconstitutes it as `transport.CapabilityUnsupportedError` so a caller can degrade instead of retrying |
| State machine refused the command on its merits (an invalid TTL, a malformed point) | 400 | `INVALID_ARGUMENT` | `service.CommandRejectedError` |
| State machine refused the command because a unique value is taken | 409 | `ALREADY_EXISTS` | `service.CommandConflictError` |
| The subsystem that would serve the command is closed on this replica | 503 | `UNAVAILABLE` | `service.SubsystemClosedError` |
| A committed command no writer of this version produced (undecodable) | 500 | `DATA_LOSS` | `service.CommandCorruptError` |
| The subsystem failed while applying the command | 500 | `INTERNAL` | `service.ApplyFaultError` |
| Restore targets a reserved prefix or key | 403 | `PERMISSION_DENIED` | unconditional, no override |
| Restore scope empty, ambiguous, or over `MaxRestoreKeys` | 400 | `INVALID_ARGUMENT` | refused whole |
| Missing permission | 403 | `PERMISSION_DENIED` | |
| Barrier sealed | 503 | `UNAVAILABLE` | fail closed |
| Not the leader, no resolver configured | 503 | `UNAVAILABLE` | otherwise routed to the leader. QUIC answers `StatusUnavailable` |
| Raft timed out the proposal or read: an election, or a leader still committing the first entry of its term | 503 | `UNAVAILABLE` | `quicraft.ErrTimeout`, whatever wrapper carried it. Retryable once a leader serves; a timed-out write may still have committed, so retry only a write made idempotent. |
| The leader stepped down with the write already in its log | 503 | `UNAVAILABLE` | `quicraft.ErrNotLeader` under `*quicraft.MaybeAppliedError`. The write may still commit under the next leader, so it is not a `NOT_LEADER` refusal and is never forwarded; retry only a write made idempotent. |

Every condition in this table has a QUIC status; the whole vocabulary is in
[the API server's status mapping](../api-server/api.md#common-status-mapping).

**How a state machine's refusal keeps its kind.** A state machine must not
fail an apply for a deterministic consequence of client input — that halts the
Raft group — so it encodes the refusal into its result instead. The encoding
carries a KIND (`protocol.AppErrorKind`: capability, invalid, conflict,
unavailable, fault, corrupt), and the service layer turns each kind into its
own typed error.

## Versioning

REST paths in this feature are unversioned (`/kv/...`) rather than `/v1/...`;
the versioned prefix is used by the control-plane surfaces. No route in this
feature is deprecated.

## Public routes

`GET /health` and `GET /v1/config/initialized` are reachable without
authentication. `GET /metrics` requires an authenticated caller but no specific
permission. Nothing else in this feature is public.
