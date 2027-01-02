# Run Modes — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Run mode is not itself an API capability — it is the property that determines
which capabilities exist. Two things are observable over the wire: the reported
profile, and the shape of a refusal.

## Reporting the effective profile

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Capabilities (incl. `mode`) | `GET /capabilities` | `Capabilities` | `admin.Capabilities` | `qrdb_capabilities` | `Client.Admin().Capabilities` | `admin:capabilities` |

The response is the node's **effective** profile: build tags ∩ run mode ∩ config,
narrowed on a raft node to what its `sm_type` serves, plus a `mode` field
(`standalone` or `raft`). Its fields:

| Field | Meaning |
|---|---|
| `mode` | `standalone` or `raft` |
| `wireVersion` | wire version number |
| `kv`, `mvcc`, `transaction`, `batch`, `watch`, `lease`, `lock`, `index` | data plane, true or false |
| `cluster`, `backup`, `rebalance` | false on a standalone node |
| `timeSeries`, `vector`, `sql`, `mysql`, `postgresql`, `etcd`, `fts`, `rag` | features behind a build tag; `etcd` also needs raft mode, and `rag` needs an entry in `embedding.providers` |
| `unencryptedAtRest` | what the node stores unencrypted; absent when there is nothing |
| `activeFeatures` | the active feature gates |

A capability reported `false` is three-way ambiguous by design — not compiled,
mode-gated, or config-disabled — and `mode` plus the build is what
disambiguates. A caller that treats `false` as "not compiled" misdiagnoses a
mode gate.

## Capability families by mode

**Available in both modes, with the same API, the same semantics and the same
errors on every transport:** KV (get/put/delete/range/scan), batch, the
transaction / compare-and-swap family, **MVCC revisions and `at-revision`
reads, watch (prefix, revision resume, cancellation), lease (grant,
keep-alive, revoke, expiry), lock**, secondary indexes, collections and entity
CRUD, database management, SQL (`qrdb_sql`), time series and vector (their
tags), plus the always-compiled core — auth, RBAC, identity, seal/barrier,
credentials, audit, REST and gRPC transports.

**Raft mode only:** etcd compatibility, cluster membership and topology,
rebalance, shard backup/restore, and IsolationRaft tenancy. These are about a
cluster or a separate product surface, not about one database's data.

Every standalone backend (memory, file, pebble, objstore) composes the MVCC
engine, so the families above are served whatever the backend, and the
capability report says `mvcc`, `watch`, `lease` and `lock` true on every one
unless the config disables a family.

MCP has no stream, so its SDK client watches by polling with a start revision
to stay gap-free. On a raft `sm_type` that keeps no revision history, the first
poll after an event needs replay, and the watch ends with the typed
`WatchStartRevisionUnsupportedError` rather than silently dropping changes
between polls.

## Refusal shape, per transport

A capability the node cannot serve — the etcd listener on a standalone node, or
a family its raft `sm_type` lacks — refuses with
`*service.CapabilityUnsupportedError`, whose message names the refused service
and, for a mode refusal, the remedy **`requires mode: raft`**.

A membership or snapshot call on a standalone node fails with
`*backend.ClusterOperationError` (`backend: cluster operation not supported:
<op>: requires mode: raft`). It takes the shape below.

A standalone daemon registers a rebalance service that refuses every verb with
`requires mode: raft`, after the permission check. It does not serve the backup
service: a call to it gets the transport's not-configured answer (REST `501 Not
Implemented`).
A standalone node built with `node.NewStandaloneNode` does serve them: a shard
backup fails with `*service.BackupUnsupportedError`, and a rebalance has no
peers to balance.

| Transport | Refusal |
|---|---|
| REST | `501 Not Implemented` |
| gRPC | `UNIMPLEMENTED` |
| Unix (gRPC over UDS) | `UNIMPLEMENTED` |
| QUIC | `Unimplemented` |
| MCP | `UNIMPLEMENTED` (−32014), with the same message |
| Embedded | `*transport.CapabilityUnsupportedError` |

That type is the one every transport's classifier maps to "this node cannot do
that", and the SDK rebuilds `transport.CapabilityUnsupportedError` from each
transport's rendering of it, so a client gets the same typed answer whichever
transport it holds. The embedded transport translates
`service.MVCCBackendRequiredError` to the same type, and passes a lock's own
errors (`LockHeldError`, `NotLockHolderError`, `LockNotFoundError`) through
unchanged while translating the lease or MVCC refusal underneath a lock.

The etcd compatibility listener is refused when it would start on a standalone
node (`server.WithStandaloneMode`): `etcd: not implemented on this server:
requires mode: raft`. The node keeps serving without it. Enabling etcd on a
database whose backend is not `raft` is refused with
`*database.EtcdRequiresRaftBackendError`.

## Go embedding: the node package

`sdk/go/node` builds a node inside a Go process. Worked examples are in the
[user guide](user.md#embed-qrdb-in-a-go-program).

```go
func NewStandaloneNode(ctx context.Context, cfg *config.Config,
	serverOpts []server.ServerOption, nodeOpts ...NodeOption) (*Node, error)

func NewClusteredNode(ctx context.Context, cfg *config.Config, members map[uint64]string,
	serverOpts []server.ServerOption, nodeOpts ...NodeOption) (*Node, error)
```

`config` is `github.com/jeremyhahn/go-qrdb/pkg/config`. `server.ServerOption` is
the `pkg/server` option type, which `sdk/go/server` re-exports as an alias. The
main methods of the node:

```go
func (n *Node) Server() *server.Server                 // the started multi-protocol server
func (n *Node) Client() *sdk.Client                    // in-process SDK client
func (n *Node) Services() *lifecycle.Node              // all service instances
func (n *Node) KVService() service.KVServicer
func (n *Node) AdminService() service.AdminServicer
func (n *Node) AuthMiddleware() *middleware.AuthMiddleware
func (n *Node) IssuerVerifier() (auth.IssuerVerifier, error)
func (n *Node) ServiceContext(ctx context.Context) (context.Context, error)
func (n *Node) Unseal(ctx context.Context, creds seal.Credentials) error
func (n *Node) EnableEncryption(ctx context.Context, scope service.BarrierScope, opts seal.MigrationOptions) error
func (n *Node) IsSealed() bool
func (n *Node) Close() error
```

`Close` tears down all resources in reverse order. It waits for an `Unseal` boot
or a system `EnableEncryption` in progress, and is safe to call twice. `Unseal`
and `EnableEncryption` after `Close` return `ErrNodeClosed`.

The full exported surface of the SDK is pinned in
[`exported_api.golden`](../../sdk/go/internal/apisurface/testdata/exported_api.golden).

### What the builders leave to you

| Concern | In `qrdbd` | In an embedded node |
|---|---|---|
| Listener TLS | the `--tls-*-file` flags and their config keys | `server.WithServerTLS` or `server.WithCeremonyCA` (`sdk/go/server`) |
| Leader forwarding | wired | `server.WithLeaderForwarding(registry)` (`pkg/server`) |
| TLS reload | the certificate files are watched, and `SIGHUP` reloads them | your program changes its own `*tls.Config` |
| Sealed-window listener | started before the node boots | `node.ServeSealedWindow` |
| Audit file logger | wired | `server.WithAuditLogger` (`sdk/go/server`) |

### Your own quicraft host

`pkg/backend/raft.HostAdapter` wraps a `*quicraft.Host` as a
`service.AdminHost`: the data host (`service.Host`) and the Raft-admin host
(`raftadmin.Host`) in one. Use it when you build the host yourself, for a custom
shard topology, and hand it to `lifecycle.BuildServices` as `Infra.Host`:

```go
import raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"

adapter := raftbackend.New(myQuicraftHost) // func New(h *quicraft.Host, opts ...Option) *HostAdapter
```

`raftbackend.NewBootstrapAdapter(adapter)` serves the bootstrap phase, before
linearizable reads are available:

```go
boot := raftbackend.NewBootstrapAdapter(adapter)
bootKVSvc := service.NewKVService(boot, shard.ShardKV)
```

### Tenant quota usage

`tenant.TenantServicer` tracks what a tenant uses next to its limits:

```go
IncrementQuotaUsage(ctx, tenantID, quota.ResourceKeys, 1) (*tenant.TenantInfo, error)
DecrementQuotaUsage(ctx, tenantID, quota.ResourceKeys, 1) (*tenant.TenantInfo, error)
GetQuotaUsage(ctx, tenantID, quota.ResourceKeys) (int64, error)
```

- The delta must be positive.
- `IncrementQuotaUsage` returns `*tenant.QuotaExceededError`, and leaves the
  counter unchanged, when `current + delta` is above a limit greater than `0`.
  A limit of `-1` is unlimited. A limit of `0` means the system default, which
  this call does not enforce.
- `DecrementQuotaUsage` stops at zero and does not fail on underflow.
- The counters are the `Current*` fields of `TenantInfo.Quotas`. An increment or
  a decrement persists the changed counter in the tenant's record. `UpdateQuotas`
  sets the limits and keeps the counters.

## Conformance

`sdk/go/conformance`'s `TestCoordinationFamilies_SameOnStandaloneAndRaft` runs
ONE suite — lease lifecycle, lease expiry deleting its keys, prefix watch,
revision resume, cancellation, lock lifecycle — against a standalone memory
node, a standalone file node, a standalone pebble node and a raft node, on REST,
gRPC, Unix, QUIC, MCP and the embedded transport, plus a standalone objstore
node on the embedded transport.

## Versioning

`GET /capabilities` is an unversioned path. Nothing here is deprecated.
