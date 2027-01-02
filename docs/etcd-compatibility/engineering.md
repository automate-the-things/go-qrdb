# etcd Compatibility — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

> **Build-tag gated: `qrdb_etcd`** (`WITH_QRDB_ETCD=1`, on by default). Disable
> with `WITH_QRDB_ETCD=0`.

## Configuration

etcd compatibility is configured **per database**, not globally. `etcd` sits
directly on the database entry, the same as `mysql` and `postgresql`:
`config.DatabaseConfig` has no `protocol` field, so a nested `protocol.etcd`
block is an unknown key and the config load refuses the file.

```yaml
databases:
  - name: k8s-prod
    backend: raft
    etcd:
      enabled: true
      listen_addr: ":2379"
      advertise_client_urls:
        - "https://node1:2379"
```

`qrdbd` checks every configured database before it creates any, and does not
start when an entry enables etcd without a `listen_addr`
(`database.EtcdListenAddrRequiredError`), on a backend other than `raft`
(`database.EtcdRequiresRaftBackendError`), or on a binary built without
`qrdb_etcd` (`service.CapabilityUnsupportedError`). `create` and `update-etcd`
refuse the same three before anything is recorded.

**The listener refuses to start, rather than fail the first request, unless:**

- The node has TLS and its authentication configured.
- The node runs in mode `raft`: the etcd listener is a raft-only surface
  (`capabilities.Etcd`).
- `raft.sm_type` is `mvcc`; any other state machine, the default `pebble`
  included, keeps no revision history.
- `listen_addr` can be bound.

A listener that cannot start does not stop the daemon. At boot, on create and
on a setting adopted from another node, the failure is logged as `etcd listener
did not follow the database's etcd setting`. On `update-etcd` it is the call's
error; the setting is recorded, and applying it again retries the listener.

`advertise_client_urls` is recorded and returned with the database. The listener
does not use it: `MemberList` answers with each member's node address.

## RPC mapping

The RPC-to-service and RPC-to-permission map is
[api.md](api.md#rpc-coverage). `translate.go` converts qrdb `kv.KeyValue`
records to etcd `mvccpb.KeyValue`, maps etcd's key and `range_end` to qrdb range
bounds, and builds the etcd response header.

## Exported surface

`pkg/api/etcd`:

- `Server`, built by `NewServer(dbName, addr string, opts ...ServerOption)`,
  with `Start`, `Stop` and `Addr`.
- `ServerOption` constructors: `WithTLS`, `WithClusterID`, `WithMemberID`,
  `WithServingGroup`, `WithMVCC`, `WithTransaction`, `WithWatch`, `WithLease`,
  `WithAdmin`, `WithClientLimiter` and `WithRequestAuthorizer`.
- `RequestAuthorizer` and `StreamGuard`, the seams the composer fills;
  `MethodPermission`, the RPC-to-permission map; `ValidateConfig`, the
  per-database config check.
- `ServerVersion`, the etcd server version `Status` reports (`3.5.13`).
- The typed errors in `errors.go`: `StartError`, `InvalidRequestError`,
  `AuthRequiredError`, `ScopeUnavailableError`, `MethodNotAllowedError`,
  `TenantMismatchError`, `PermissionDeniedError` and
  `RevisionHistoryRequiredError`.

## Invariants

- **A listener serves exactly one database.** `startEtcd` resolves the
  database's MVCC, transaction, watch and lease services through the
  per-(tenant, database) service registry for the database's owning tenant; it
  is never handed the raw shard. A watch or lease service the database does not
  serve is left unregistered; any other resolution error, a missing
  transaction service included, refuses the start.
- **Every RPC is authenticated and authorized.** `etcd.RequestAuthorizer` runs
  as a unary and a stream interceptor: the node's authenticator chain, a
  refusal for a caller from another tenant (the system tenant included), the RPC's permission
  for the owning tenant, and a fresh registry resolution so a sealed or dropped
  database is refused on the next request.
- **The RPC-to-permission map is default-deny** (`etcd.MethodPermission`). An RPC
  without a row — the `Auth` service, member changes, `Defragment`, `Snapshot`
  and the other maintenance verbs — is refused before its handler runs.
- **The listener refuses to start without TLS and an authorizer**
  (`etcd.AuthRequiredError`), and the composer refuses without a database
  catalog or service registry (`etcd.ScopeUnavailableError`).
- **A write is one entry.** `Put`, `DeleteRange` and `Txn` are each one
  `TransactionService.Execute`: compares are evaluated and the chosen branch is
  applied at one revision, and the answer comes from that entry. A `Put` with
  `ignore_value` or `ignore_lease` reads the key first and writes under a compare
  that its mod revision is unchanged, trying up to 16 times.
- **A `Range` is one read at one revision.** The keys, `count`, `more` and the
  header revision all come from that read. `count` is every key in the range at
  that revision; the mod and create revision bounds do not reduce it. With a
  `limit` it loads the values of the keys it answers and no others, except when
  it sorts by value.
- **`Compact` compacts this database's history only.** The namespaced MVCC
  service compacts the database's own `<tenant>/<database>/` prefix (its whole
  shard under raft isolation); revisions stay store-global on the shared shard,
  and the compaction floor is per database. The owning tenant's identities
  holding `mvcc:compact` may compact; no other tenant may, the system tenant
  included.
- **`Compact` answers with etcd's revision errors.** A revision the database is
  already compacted to is `rpctypes.ErrGRPCCompacted`, one above the current
  revision `rpctypes.ErrGRPCFutureRev` (both `OUT_OF_RANGE`, etcd's own
  messages), so `kube-apiserver`'s compactor reads them exactly as it would
  from etcd.
- **A `Watch` from a compacted revision is etcd's compacted watch.** A start
  revision at or below the database's compaction floor is answered as etcd
  answers it: the watch is created, then cancelled by a response whose
  `CompactRevision` is the floor, which an etcd client reports as
  `rpctypes.ErrCompacted` -- `kube-apiserver`'s reflector relists on it. The
  same response ends a watch whose replay compaction overtook. The floor is
  the watched range's own (`watch.CompactedError`), never another database's.
- **A refused create is etcd's failed create.** Any other refusal -- an empty
  key, a permission or scope refusal from the watch service -- is `Created` and
  `Canceled` with watch ID `-1` and the reason, which the client returns as the
  watch's error; a watch that ends for a reason (an overflowed consumer, the
  database ceasing to serve) is cancelled with that reason rather than going
  silent.

## Error semantics

| Condition | Behavior | Fails closed? |
|---|---|---|
| Built without `qrdb_etcd` | enabling etcd is refused before anything is persisted: `service.CapabilityUnsupportedError` ("requires build tag qrdb_etcd") | **yes** |
| Node in mode `standalone` | listener refused: `service.CapabilityUnsupportedError` ("requires mode: raft") | **yes** |
| TLS or the node's authentication not configured | listener refused: `etcd.AuthRequiredError` | **yes** |
| Database on a backend other than `raft` | enabling etcd is refused: `database.EtcdRequiresRaftBackendError` | **yes** |
| No database catalog or service registry to confine the listener | listener refused: `etcd.ScopeUnavailableError` | **yes** |
| Client presents no certificate | `UNAUTHENTICATED` on every RPC | **yes** |
| Caller from another tenant | `PERMISSION_DENIED` with the generic `etcd.PermissionDeniedError` text; the detail (`etcd.TenantMismatchError`) is logged server-side only | **yes** |
| Any RPC without a permission mapping, including `Auth.*` | `PERMISSION_DENIED` | **yes** — no fallback to password auth |
| Database sealed or dropped after the listener started | `UNAVAILABLE` / `NOT_FOUND` on the next RPC, and open streams end with it | **yes** |
| Missing permission for the mapped operation | permission denied on the RPC | **yes** |
| Compacted revision requested | etcd's compacted-revision error; a `Watch` is created then cancelled with `CompactRevision` set to the floor | **yes** |
| `Compact` to a revision already compacted, or above the current one | `ErrGRPCCompacted` / `ErrGRPCFutureRev`; nothing changes | **yes** |
| Barrier sealed | requests refused | **yes** |
| Serving Raft group unknown or not held by this node | `MemberList` and `Status` are `UNAVAILABLE` | **yes** |
| The state machine keeps no MVCC revision history (the default `pebble`) | the server refuses to start (`etcd.RevisionHistoryRequiredError`); a `Put` that reaches one is `FailedPrecondition`, never revision 0 | **yes** |
| The database has no transaction service (no stock composition; an embedder's own service registry) | the server refuses to start (`service.CapabilityUnsupportedError`): a put or delete is never answered from a separate read | **yes** |

**Streams end when their database stops serving.** A `Watch` or
`LeaseKeepAlive` stream is guarded by its database (`etcd.StreamGuard`): the
moment the database is sealed or dropped, the stream ends with the sealed
refusal (`UNAVAILABLE`) or the dropped database's `NOT_FOUND`, even when the
client sends nothing more. The watch streams of the other transports (gRPC
and Unix `Watch`, QUIC, REST) end the same way, because every watch on a
catalogued database is opened through the service registry, which ties it to
the database. Authentication and the RPC's permission
are decided when a stream opens: a change to the caller's roles applies to its
next stream, not to one already open.

Typed errors live in `pkg/api/etcd/errors.go`; configuration validation in
`config.go`.

## Package structure

The file layout of `pkg/api/etcd` is in
[architecture.md](architecture.md#package-structure).

## Test strategy

```bash
make test-etcd            # etcd API tests
make coverage-etcd        # etcd coverage; fails below COVER_MIN (91%)
```

- **Unit**: per-RPC translation round-trips, authorization mapping for each
  operation in the table and default-deny for every other RPC, the refusal to
  start without authentication or a scope, and confinement: a listener resolved
  through the service registry returns only its database's keys from a store
  shared with other tenants and databases, refuses another tenant's caller and
  an unauthenticated one, and refuses the next RPC once the database is sealed.
  `Watch` is also driven through the upstream etcd client.
- **Integration**: `clientv3` flows for KV, `Txn`, `Watch`, leases, `Compact`,
  `MemberList` and `Status` in `test/integration/etcd_test.go`
  (`make integration-test-etcd-compatibility`) and the Range, DeleteRange and
  Put flows in `test/integration/etcd_range_delete_test.go`
  (`make integration-test-etcd-range-delete`), against a self-spawned `qrdbd`. The
  per-transport accounting is the `etcd-compatibility` row of
  [test/integration/COVERAGE.md](../../test/integration/COVERAGE.md).

No test runs Kubernetes code. These integration tests, in `test/integration`,
drive the behaviour `kube-apiserver` depends on with the upstream etcd client:

| Behaviour | Test | Nodes |
|---|---|---|
| Of two clients racing a compare-and-swap `Txn` on one revision, exactly one wins | `TestEtcd_TxnCreateIfAbsentAndRace` | one |
| Of several clients racing a compare-and-swap on one key, exactly one wins and calls `Compact`; compacted and future revisions are then refused | `TestEtcd_CompactionCycleRace` | three, through one node's listener |
| A watch from a compacted revision ends with etcd's compacted error | `TestEtcd_WatchCompacted` | one |
| `Status` reports the new leader after a leadership transfer | `TestEtcd_StatusLeaderAfterTransfer` | three |
| KV and lease calls succeed or answer `UNAVAILABLE` while the leader changes | `TestEtcd_LeaderChangeAnswersUnavailable` | three, through one node's listener |

Not tested through the listener: the API server's own storage and integration
tests, etcd's robustness tests, and linearizability under leader kills. The
[cluster verification](../cluster-verification/api.md) harness checks
linearizability under a leader kill over QUIC, gRPC or REST only.
`kube-apiserver` is not a supported client ([api.md](api.md#kubernetes)).

## Observability

- `Maintenance.Status` reports the serving Raft group: `Leader` (0 when there is
  none), `RaftTerm`, `IsLearner`, and the last applied index as both `RaftIndex`
  and `RaftAppliedIndex`. `Version` is `etcd.ServerVersion`. `DbSize` and
  `DbSizeInUse` are the bytes of the database's live keys and values, at the
  header's revision. A changed revision costs one walk of the keyspace; the size
  is cached until the revision moves.
- Response headers carry cluster ID `0`, and member ID `0` except on
  `MemberList` and `Status`, which name members by Raft replica ID. Lease,
  `MemberList` and `Alarm` headers carry no revision.
- `Maintenance.Alarm` returns no alarms.
- Log events, each carrying `database`: `etcd server started` (with `addr`),
  `etcd server stopped`, and `etcd server error` (with `error`) when serving
  ends in an error. A caller from another tenant is logged as `etcd request
  refused`. The listener exports no metrics of its own.
- Each RPC's permission decision is audited by the auth middleware, through
  [../audit/](../audit/) like any other data-plane access.
