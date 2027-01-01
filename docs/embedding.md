# Embedding QRDB

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-10-22
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

QRDB can be embedded directly into Go applications via the `sdk/go/node` package. Two builder functions cover the most common deployment shapes:

| Builder | Description |
|---|---|
| `NewStandaloneNode` | Engine-direct (no Raft). Suitable for single-process apps, edge deployments, CLI tools, and unit tests. Uses `pkg/backend.LocalBackend`. |
| `NewClusteredNode` | Full Raft consensus via `go-quicraft`. Suitable for multi-node HA clusters. Uses `pkg/backend/raft.HostAdapter`. |

Both builders return a `*node.Node` that exposes:

```go
type Node struct { ... }

// Server returns the started multi-protocol server.
func (n *Node) Server() *server.Server

// Client returns an in-process SDK client connected to this node.
func (n *Node) Client() *sdk.Client

// Services returns the lifecycle.Node aggregating all service instances.
func (n *Node) Services() *lifecycle.Node

// KVService returns the node's KVServicer.
func (n *Node) KVService() service.KVServicer

// AdminService returns the node's AdminServicer.
func (n *Node) AdminService() service.AdminServicer

// Close tears down all resources in reverse order. It blocks until an
// in-flight Unseal boot or system EnableEncryption finishes, and is
// idempotent; Unseal and EnableEncryption after Close return ErrNodeClosed.
func (n *Node) Close() error
```

---

## Trust model

**The embedded transport (`n.Client()`) authorizes through the same
`AuthMiddleware` as the network transports.** The node builds one
`AuthMiddleware` and hands that instance to the server and to the embedded
transport alike (`n.AuthMiddleware()` returns it), so an in-process call is
checked against the identity its context carries, under the same
`pkg/permission` entry REST, gRPC, QUIC, Unix and MCP apply to the same
operation. With auth disabled there is no middleware and the embedded
transport admits every call, as a network transport run with
`--auth-enabled=false` does.

**A handler on a node listener verifies a client certificate through the
node.** `n.IssuerVerifier()` returns the node's dynamic client-auth trust pool,
the one its mTLS authenticator verifies against, and
`sdk.ResolveVerifiedChains(ctx, state, verifier)` returns the chain it verified,
which a connection the pool admitted does not carry in `VerifiedChains`
(`docs/identity-rbac/api.md`).

**The service handles (`n.Services()`, `n.AdminService()`) are a fully
trusted, in-process surface with no authorization of their own.** Every
transport, embedded included, enforces permissions in its own handler or
middleware layer — REST middleware, the gRPC interceptor reading a proto
method's permission option, QUIC's `handleIf`, MCP's `Perm` field, the
embedded transport's `authorize` — and every one of those sits in front of
the SAME service methods the service handles expose directly, with nothing
in between. A service method like `AdminService.AddMember` or
`AdminService.MintJoinToken` performs no permission check of its own;
authorization is a property of the HANDLER a transport interposes, and a
service handle has none.

An embedding Go process calling `n.Services()` is its own admission
control, the same way a library call does not re-authenticate its caller.

**The desktop webview is the operator's own local UI, not an untrusted
party** -- it is the one surface this specific embedder exposes a human
operator through, on a machine that operator already controls. Ordinary
cluster admin verbs (`addMember`, `removeMember`, `setNodeCompaction`, and
their siblings) may stay wired through it: an operator clicking a button
in their own desktop app is exercising the same authority they would have
from the CLI on the same machine, and refusing those verbs there would not
add security, only friction.

**A secret-bearing output is never returned through the webview.** The
rule is about what a response carries, not which verb it names. The one
such output is
`admin.mintJoinToken`'s minted token, a credential that admits a new node
to the whole cluster (`ScopeCross`; see
[clustering/architecture.md](clustering/architecture.md)).
`sdk/typescript/src/wails.ts`'s `admin.mintJoinToken` throws
`NotImplementedError`, and `AdminBinding` has no method for it: a token
minted there would sit in the webview's JavaScript heap, on a surface that
renders content (on some platforms a loaded remote page or a plugin) the
desktop process does not fully control.

If a desktop or other local-UI surface genuinely needs to mint a join
token, the fix is a narrower, dedicated binding that keeps the token off
the webview's own JavaScript entirely (written to a file the operator
copies by hand, for instance) -- not a general exception to this rule,
and not an assumption that "the operator's own machine" extends to
whatever that webview happens to be rendering at the time.

---

## Standalone node

A standalone node is engine-direct: writes are applied immediately to an MVCC engine over an in-memory or on-disk storage backend under a `LocalBackend` (`lifecycle.NewLocalEngine`). No quicraft host is created, no `StartShard` is called, and no Raft WAL or nodehost directory is written.

### Minimal (memory backend)

```go
import (
    qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
    "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir = ""          // empty → memory backend
cfg.Protocols.REST = false      // disable listeners if not needed
cfg.Protocols.GRPC = false

n, err := node.NewStandaloneNode(ctx, cfg, nil)
if err != nil { ... }
defer n.Close()

client := n.Client()
if err := client.KV().Put(ctx, "key", []byte("value")); err != nil { ... }
```

### On-disk (PebbleDB backend)

```go
cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir = "/var/lib/myapp/data"
cfg.Protocols.REST = true
cfg.Server.AdminPort = 9000

n, err := node.NewStandaloneNode(ctx, cfg, nil)
```

### On-disk, lean (file backend, DAO)

`sdk/go/examples/leanstandalone` is a complete, runnable program for the
smallest useful embedding:

- a standalone node on the `file` backend (`cfg.Databases[0].Backend = "file"`)
  with no listeners;
- an application service principal (`node.WithServicePrincipal` plus
  `sdk.RegisterPermissionRoleGrant`), so calls over `n.Client()` are
  authorized;
- an entity DAO over `sdk.NewKVStoreAdapter`.

Build it with `-tags codec_json`.

The example is the fixture of the lean-standalone build gate
([run-modes/architecture.md](run-modes/architecture.md#the-lean-standalone-embedding)).
That gate holds such an embedding to a dependency graph without the Raft host,
PebbleDB, the network API servers or the unused feature packages. The graph
does not meet that target yet, and the gate keeps it from growing.

### DAO stores over your own storage or the node's services

A DAO (`sdk.NewDAO`, `sdk.NewDAOTransactional`) runs over any `sdk.KVStore`.
Three constructors give you one:

| Store | Use it when | Indexes it maintains | Guarded batches |
|---|---|---|---|
| `sdk.NewEmbeddedKVStore(storage.Storage)` | you own the storage (for example `sdkstorage.NewPebbleStorage`) and want no node at all | single-field and unique indexes, and compound indexes (`sdk.CompoundIndexDef`), updated on every write; a non-JSON or field-less overwrite removes the record's old entries | yes: `PutAllIfAllUnchanged` applies the batch as one KV-engine transaction, all-or-nothing, with the unique check and index updates of the same step (a unique conflict is `ErrConflict`; two writes of one batch sharing a unique compound tuple are refused too), so `NewDAOTransactional` and `sdk.NewDAOUnitOfWork` work over it |
| `server.NewServiceKVStore(kv, index, txn)` (package `sdk/go/server`) | you run a node and want the DAO over its services, `n.Services().KV`, `.Index` and `.Transaction` | single-field and unique indexes. Compound definitions are refused with `sdk.ErrKVIndexUnsupported`: the query builder (`Find().Where(...)`) answers compound-field lookups by scanning, and a named compound-index query (`QueryByCompoundIndex`) returns that error | yes: `PutAllIfAllUnchanged` applies a batch all-or-nothing, so `NewDAOTransactional` and `sdk.NewDAOUnitOfWork` work over it |
| `client.KVStore()`, or `sdk.NewKVStoreAdapter(client.KV(), client.Index())` (which returns `(sdk.KVStore, error)`) | your code talks to a node through a client (`n.Client()` or a remote transport), with authorization on every call | the node's single-field and unique indexes, through the client; a named compound-index query returns `sdk.ErrKVIndexUnsupported`, as on the service store | yes: `PutAllIfAllUnchanged` sends the batch to the node as one guarded transaction, all-or-nothing (`kvstore_adapter_guarded_batch_test.go`), so `NewDAOTransactional` and `sdk.NewDAOUnitOfWork` work over it |

On the service and client stores a plain non-JSON overwrite keeps the record's
old index entries until the owner rules on a versioned plain-put op, so store
JSON objects through a DAO.

The embedded store refuses to index a nested entity type (an entity type
containing `/`) with `sdk.ErrKVIndexUnsupported`, so a DAO over it scans for
that type instead.

All three stores give a DAO the same results for save, get, list, index
lookup, unique refusal, a unique value moved from one entity to another, and
delete. In `sdk/go/conformance`, `TestDAOStoreParity` checks the service store
against the embedded store on a standalone node and on a single-node raft
group, and `TestDAOStoreParity_ClientStore` runs the same table over the
client store on REST, gRPC, QUIC, MCP, Unix and the embedded transport. The
only difference either allows is the named compound-index query: the
embedded store answers it, and the service and client stores return
`sdk.ErrKVIndexUnsupported`. The table also runs a unit of work of two saves,
a guarded batch whose stale guard is refused and writes nothing, and a
guarded batch refused on a unique conflict that writes nothing, with the same
outcome on all three stores. Only the embedded store types that refusal as
`ErrConflict`; the service and client stores refuse it with their own error.
`TestDAOClientStore_CLI_PerProtocol`
(`test/integration`) shows that a DAO over each of REST, gRPC, QUIC, MCP and
Unix and the `qrdb` CLI on the same transport see the same records. A DAO
save is read by `qrdb kv get`. A `qrdb kv put` is found through the DAO's
unique index and holds its unique value. A `qrdb kv del` is seen by the DAO
and frees the value. A unit of work committed through the client store is
read back by `qrdb kv get`.

A `NewDAOTransactional` transaction is all-or-nothing. `Commit`, and the
`dao.BatchSave`, `dao.BatchDelete` and `dao.WithTx` helpers built on it,
apply every queued save and delete as one `PutAllIfAllUnchanged` batch, the
path `sdk.NewDAOUnitOfWork` uses. Every `SaveWithCondition` is evaluated
before anything is written and the batch is guarded on the exact bytes (or
absence) the condition saw, so a record changed after evaluation refuses the
whole commit. The refusals are: a failed condition (`sdk.IsDAOConditionFailed`),
a guard that no longer holds (`sdk.IsDAOTransactionCommitError` wrapping
`sdk.ErrKVNotApplied`), an ID collision (`*sdk.DAOIDCollisionError`), and a
store without `sdk.MultiGuardedBatchKVStore`
(`*sdk.DAOAtomicBatchUnsupportedError`; there is no one-op-at-a-time
fallback). Each leaves the store unchanged. The `TestTransactional_*` cases in
`sdk/go/conformance` check this over the embedded store and the service
store on a standalone node and on a single-node raft group.

A DAO with a unique index over your own Pebble storage
(`ExampleNewEmbeddedKVStore` in `sdk/go/example_dao_stores_test.go`, compiled
and run by `go test`):

```go
stg, err := sdkstorage.NewPebbleStorage(sdkstorage.DefaultPebbleConfig(dir))
if err != nil {
	return err
}
defer stg.Close()

store, err := sdk.NewEmbeddedKVStore(stg)
if err != nil {
	return err
}
accounts, err := sdk.NewDAO(store, "account", func() *Account { return &Account{} })
if err != nil {
	return err
}
if err := accounts.Save(ctx, &Account{ID: 1, Email: "ada@example.test"}); err != nil {
	return err
}
found, err := accounts.QueryOneByIndex(ctx, "Email", "ada@example.test")
```

To build the same DAO over a running node's services:

```go
svc := n.Services()
store, err := server.NewServiceKVStore(svc.KV, svc.Index, svc.Transaction)
if err != nil {
	return err
}
accounts, err := sdk.NewDAOTransactional(store, "account", func() *Account { return &Account{} })
```

### Tenant stores from a program that dials the cluster

A program that keeps records in the tenants of a cluster it does not host gets
a `sdk.TenantStoreResolver` from `sdk.NewRemoteTenantStoreResolver`. It works
over REST, gRPC, QUIC, MCP and the Unix socket:

```go
resolver, err := sdk.NewRemoteTenantStoreResolver(sdk.RemoteTenantStoreConfig{
	Credentials: credentials, // a sdk.TenantCredentialSource
	Dial: func(_ context.Context, tenantID string, tlsConfig *tls.Config) (transport.Transport, error) {
		return grpc.New(transport.WithAddress(address), transport.WithTLSConfig(tlsConfig))
	},
	Database:    "records",
	TrustDomain: "qrdb.cluster",
	RootCAs:     roots,
})
if err != nil {
	return err
}
defer resolver.Close()

store, err := resolver.Resolve(ctx, "acme")
```

Every field is required; a missing one is refused with
`*transport.ConfigError`.

- **The store is one named database of the tenant.** The tenant creates it. The
  resolver creates none, and a tenant without it is refused with
  `*transport.DatabaseNotFoundError`. `Database` cannot be the default database
  or a name reserved for node state.
- **The credential is a client certificate the tenant issued**, with its key,
  which may be any `crypto.Signer`. `Credentials` is asked for it by tenant id
  and returns nil when it has none. The empty id is the system tenant: it is
  asked for as `sdk.SystemTenantID` and needs a certificate of that tenant.
- **The certificate is checked before anything is sent.** `TrustDomain` is the
  cluster's (`auth.cluster_trust_domain`), by which `sdk.TenantFromCert` reads the
  tenant of a certificate. A certificate of another tenant or of none, and a
  delegation certificate, are refused with
  `*sdk.TenantCredentialMismatchError`; a tenant without a certificate with
  `*sdk.TenantCredentialNotFoundError`.
- **Each tenant has a connection of its own.** `Dial` returns a transport that is
  not connected yet and uses the TLS configuration it was given, which belongs to
  that one call. It may set the `ServerName` the tenant is reached by. The
  resolver connects the transport; a connection is closed by that transport's
  `Close`. `Dial` is called for several tenants at once and must not resolve the
  tenant it dials.
- **The program's principal needs `databases:read`**, with which `Resolve` looks
  the database up when it opens the connection, and the permissions of the calls
  it makes on the store.

The store has the guarded writes and the indexes of `client.KVStore()` over the
same transport, so a DAO runs over it as over that one. Its errors, and those of
`Resolve`, say what happened to a write:

| Outcome | Error |
|---|---|
| The tenant is sealed | matches `sdk.ErrTenantStoreSealed`; nothing was written |
| No connection could be made, the request was never sent, or the node is sealed as a whole | `*sdk.TenantStoreUnreachableError`, which matches `sdk.ErrTenantStoreSealed` and keeps the cause; nothing was written |
| The request was sent and its answer was lost | the transport's error, which does not match `sdk.ErrTenantStoreSealed`: the write may have been applied |
| The resolver was closed during the call | holds `*sdk.ClientClosedError` and does not match `sdk.ErrTenantStoreSealed`: the write may have been applied |

Resolve a tenant for each use and do not keep the store. An open connection is
returned without a request to the server. After an operation has failed in a way
an ended connection could explain, the next `Resolve` asks the connection once
and opens a new one when it has ended.

`Credentials` is asked on every `Resolve`, and its answer decides what happens to
the tenant's connection, so the source should answer from memory:

| Answer | Connection |
|---|---|
| The certificate in use | stays |
| Another certificate of the tenant | a new one is opened with it, and the old one closes when the calls on it have ended; when the new one cannot be opened, `Resolve` returns the error and the old one stays |
| No certificate, or one that is not the tenant's own | closes when the calls on it have ended; the tenant is refused |
| Another error | stays; `Resolve` returns the error |

To withdraw a credential, have the source stop returning it and resolve the
tenant once: until then its connection stays open. A store that was resolved
before uses the connection its tenant has at the time of each call. When there is
none, the call is refused with `*sdk.TenantStoreUnreachableError` and nothing is
sent.

Calls that resolve one tenant at the same time share one dial, and the dial of
one tenant holds no other. A connection that has not been used for five minutes
is closed, and the next `Resolve` opens another. `Close` closes every connection
and ends the calls in progress.

### Injecting hardware crypto options

`serverOpts` is forwarded verbatim to `server.New`. Pass
`server.WithStrategyRegistry`, `server.WithBarrierKeyProvider`,
`server.WithPINBackend`, and `server.WithFactorRegistry` here so hardware-backed
seal strategies, barrier key providers and authentication factors from go-xkms
are wired in at composition time. The builders forward the registry and the
provider into the tenant service before `server.New` runs.

```go
n, err := node.NewStandaloneNode(ctx, cfg,
    []server.ServerOption{
        server.WithStrategyRegistry(myStrategyRegistry),
        server.WithPINBackend(myTPMPINBackend),
        server.WithFactorRegistry(myFactorRegistry),
    },
    node.WithSealPassphrase(passphrase),
)
```

### Seal barrier (encryption at rest)

Enable the barrier in the config and supply the passphrase via `WithSealPassphrase`:

```go
cfg.Seal.Enabled  = true
cfg.Seal.Strategy = "passphrase"

n, err := node.NewStandaloneNode(ctx, cfg, nil,
    node.WithSealPassphrase([]byte("admin-secret")),
)
```

The barrier is auto-unsealed during construction. The data-plane PebbleDB is opened on top of `pkg/seal/encfs` so all on-disk data is encrypted at rest.

---

## Clustered node

A clustered node creates a `quicraft.Host`, starts the system KV shard with a subsystem-aware MVCC state machine factory (lessor + watch hub + time-series), and wraps the host with `pkg/backend/raft.HostAdapter` to satisfy `service.Host`.

### Single-node cluster (no transport)

A single-entry `members` map automatically selects `quicraft.WithoutTransport()` so no QUIC port is needed:

```go
cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir  = "/var/lib/myapp/raft"
cfg.Raft.ReplicaID = 1
cfg.Protocols.REST = true

n, err := node.NewClusteredNode(ctx, cfg,
    map[uint64]string{1: "127.0.0.1:63001"},
    nil,
)
```

The embedded node carries the same node identity and platform-init signer as
a `qrdbd` node, through the same composition. A single-node cluster handed no
identity (no `WithRaftMTLS`, `WithClusterCAKeyProvider` or
`WithClusterCAMaterial`) issues its own the way `qrdbd` does with no TLS
flags: on the first boot it generates a cluster CA and a node certificate
naming its Raft address into `cfg.Raft.DataDir`, and loads them from there on
every boot after. The CA key leaves the disk once it is in the replicated
store. The platform signs a raft tenant's auto-unseal init statement with that
identity, so such a tenant can be created on the node. A node given the
cluster CA but no node certificate has no signer and refuses that create with
`*tenant.InitStatementRequiredError`; the signed statement is never skipped.
An identity that can be neither loaded nor generated fails construction with
`*node.ClusterIdentityError`.

### Multi-node cluster

```go
members := map[uint64]string{
    1: "10.0.0.1:63001",
    2: "10.0.0.2:63001",
    3: "10.0.0.3:63001",
}
cfg.Raft.RaftAddress  = "10.0.0.1:63001"
cfg.Raft.ListenAddress = "0.0.0.0:63001"
cfg.Raft.ReplicaID     = 1
// The Raft identities of the OTHER replicas; this node's own is derived
// from its certificate. node.MemberIdentityFromPEM(peerCertPEM) computes one.
cfg.Raft.MemberIdentities = "2=spki:…,3=spki:…"

n, err := node.NewClusteredNode(ctx, cfg, members, nil,
    node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
)
```

A node handed its cluster identity with `WithRaftMTLS` and no cluster CA key
of its own (neither `WithClusterCAKeyProvider` nor `WithClusterCAMaterial`)
runs on operator-supplied TLS, exactly as `qrdbd` does with `--tls-ca-file`,
`--tls-cert-file` and `--tls-key-file`: it holds no self-issued cluster CA,
and the CA its identity was issued under is its cluster CA -- the anchor that
decides which peers may forward on a caller's behalf and which certificates
authenticate for any tenant. Verbs that sign with the cluster CA (ceremony
CSR signing, officer registration, join tokens) refuse on such a node, as on a
BYO-TLS `qrdbd` node; give the node a cluster CA key to use them.

#### Injecting the cluster CA key

An embedder that keeps the cluster CA's key in an HSM, a TPM or a cloud KMS
injects it as a `cakey.Provider` -- `cakey.Adapter` wraps any signer -- and
the node signs with it, as `qrdbd` and `pkg/server` do:

```go
ca := sdk.CAKeyAdapter{SignerFunc: hsmSigner, CertificateFunc: operatorCACert}
n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
    node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
    node.WithClusterCAKeyProvider(ca), // the cluster CA (Key A): never generated, never stored
)
```

`sdk.CAKeyAdapter`, `sdk.CAKeyProvider` and `sdk.CAKeyProviderFactory` are the
`pkg/cakey` types, re-exported, so an embedder imports only `sdk/go/...`.

With a provider injected the node is no longer BYO-TLS: its cluster CA is the
provider's certificate, CSR signing and officer registration sign with it, and
member-side CSR join (`cluster_join.enabled`, `cluster_join.listen_host`,
`cluster_join.listen_port`) runs exactly as on `qrdbd` -- the node records its
own join identity as admitted, starts the join listener, and serves the
join-token verb from the same store. The per-tenant login CA (Key B) is
injected separately, through `node.WithCertKeyProviderFactory` (one key per
tenant). An embedder that runs its own login CA instead -- one that publishes
CRLs and answers OCSP, say -- replaces it whole with `node.WithCertProvider`;
the two are mutually exclusive, and a node given both fails to build with
`*sdkserver.CertProviderConflictError`. See
[certificate-authority/architecture.md](certificate-authority/architecture.md#injection).

#### Tenant defaults

A tenant with no quotas or entitlements of its own gets the configuration's
`tenant.default_quotas` and `tenant.default_entitlements`, read exactly as
`qrdbd` reads them; `node.WithDefaultTenantEntitlements` overrides the
configured entitlements.

A multi-node Raft transport requires mTLS material (`WithRaftMTLS`) and the
member identities: go-quicraft admits a member by its identity alone, and a
founding node missing one is refused at start. See
[clustering/architecture.md](clustering/architecture.md#member-identities).
Its Raft address cannot use port 0.

### Forwarding the client's calls to a replica

A clustered node holds a replica of only some raft databases. Its embedded
client presents no credential, so for that client's call to a database the
node holds no replica of to be forwarded, configure the identity it forwards
as -- a client certificate and key the cluster CA issued for a user of the
tenant:

```go
caller, err := tls.LoadX509KeyPair(callerCertFile, callerKeyFile)
n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
    node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
    node.WithEmbeddedCaller(caller),
)
```

Every forward authenticates that certificate as the node's QUIC listener
authenticates a client's, and the replica authorizes that identity. The node
must hold the tenant's key: a clustered embedded node takes part in the
cluster's tenant key transport as `qrdbd` does, so enable REST (the key
routes) and, when nodes share a host on distinct admin ports, set
`auth.peer_admin_urls`. Without
`WithEmbeddedCaller` such a call fails with `*placement.NotAReplicaError` and
the replica set; the node never forwards as itself. `serverOpts` must carry
the cluster CA (`server.WithCACertPool`) and the node's TLS identity, and the
replicas must serve QUIC. See
[replica-forwarding/api.md](replica-forwarding/api.md#embedded).

### Pre-bound listeners

To serve REST and gRPC on kernel-assigned ports without a reservation race,
bind the sockets and hand them over in `serverOpts`:

```go
restLn, _ := net.Listen("tcp", "127.0.0.1:0")
h3, _ := net.ListenPacket("udp", restLn.Addr().String())
grpcLn, _ := net.Listen("tcp", "127.0.0.1:0")

n, err := node.NewStandaloneNode(ctx, cfg, []server.ServerOption{
    server.WithRESTListener(restLn),
    server.WithRESTPacketConn(h3), // optional; must share restLn's host and port
    server.WithGRPCListener(grpcLn),
})
```

The node owns the sockets from then on: every server it builds — including the
one an in-process encryption migration rebuilds — serves on them, and
`Node.Close` closes them. `server.WithQUICPacketConn` and
`server.WithMCPListener` do the same for the QUIC transport and MCP when those
protocols are enabled. See
[api-server/architecture.md](api-server/architecture.md#pre-bound-sockets).

---

## Daemon-only concerns

The following concerns are **not** provided by the builders and remain in `cmd/qrdbd`. They can be passed in as `server.ServerOption` or callbacks if the embedder wants them:

| Concern | How the daemon handles it |
|---|---|
| Leader forwarding | `server.WithLeaderForwarding(registry)` |
| SIGHUP TLS reload | `signal.Notify` goroutine calling `bundle.Reloader.Reload()` |
| Sealed-window listener | `lifecycle.BuildSealServicesOnly` + `awaitUnseal` before `initializeNode` |
| Audit file logger | `server.WithAuditLogger(...)` |

Embedders that need these features pass the corresponding `server.ServerOption` values in the `serverOpts` slice.

---

## Per-Tenant Infrastructure & Enable-Encryption

Both the daemon (`cmd/qrdbd`) and the embedded node (`sdk/go/node`) are sibling
composition roots over the shared `pkg/server` core. Both wire the per-tenant
infrastructure (tenant host registry, Raft backend factory, shard reconciler)
through `server.BuildTenantInfra`.

To opt in to per-tenant features on an embedded node, use the
`node.WithTenantIsolation()` builder option. It requires the seal barrier
(`cfg.Seal.Enabled`) and at least one volume pool (`cfg.Storage.VolumePools`):

```go
cfg.Seal.Enabled  = true
cfg.Seal.Strategy = "passphrase"
cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: "/var/lib/myapp/volumes"}}

n, err := node.NewStandaloneNode(ctx, cfg, nil,
    node.WithSealPassphrase([]byte("admin-secret")),
    node.WithTenantIsolation(),
)
```

The barrier is auto-unsealed during construction. All on-disk data is encrypted
at rest via the storage barrier.

#### The Raft WAL

A sealed clustered node writes its Raft WAL under the same system barrier,
through `database.NewRaftWAL`, the code path qrdbd uses:

| Posture | WAL |
|---|---|
| Seal disabled | written `WithoutEncryption` (plaintext, like every other byte) |
| Sealed, single- or multi-member, system protection encrypting or `none` | the multiplex: shared system-barrier WAL plus per-tenant dedicated WALs for `dedicated_wal` databases; under protection `none` it encrypts once encryption is enabled |

The WAL directory records its format in `<data-dir>/wal/.qrdb-wal-format`.
A WAL written `WithoutEncryption` is **refused, not converted**, under a
sealed node: unsealing the node over it fails with `*database.RaftWALFormatError`. Start the node from an empty WAL
directory, and a cluster replica re-syncs from its peers.

### Tenant-scoped enable-encryption (with isolation enabled)

Migrate a tenant's barrier from plaintext or auto-unseal to a keyed strategy:

```go
import qrdbsdk "github.com/jeremyhahn/go-qrdb/sdk/go"

// scope is passed by value (qrdbsdk.BarrierScope = service.BarrierScope);
// opts is qrdbsdk.MigrationOptions (= seal.MigrationOptions).
scope := qrdbsdk.BarrierScope{
    Kind:     qrdbsdk.ScopeTenant,
    TenantID: "acme",
}

creds, err := qrdbsdk.NewCredentials(ctx, []byte("tenant-secret"))
if err != nil { ... }

err = n.EnableEncryption(ctx, scope, qrdbsdk.MigrationOptions{
    TargetStrategy: qrdbsdk.StrategyPassphrase,
    Mechanism:      qrdbsdk.MechanismSwap,
    Availability:   qrdbsdk.AvailabilityOnline,
    Credentials:    creds,
})
```

Both `StrategyNone` (plaintext) and `StrategySystemBarrier` (auto-unseal) are
valid migration sources. User-credential strategies (`passphrase`, `shamir`) are
not eligible sources. The embedded node recycles the tenant's dedicated Raft host
in-process with no data loss. See
[seal/enabling-encryption.md](seal/enabling-encryption.md) for full details.

---

## Exported HostAdapter

`pkg/backend/raft.HostAdapter` wraps `*quicraft.Host` to satisfy `service.Host` (the data host) and `raftadmin.Host` (the Raft-admin host), together `service.AdminHost`. Embedders that build their own quicraft host (e.g. for custom shard topologies) can use it directly:

```go
import raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"

adapter := raftbackend.New(myQuicraftHost)
// adapter satisfies service.AdminHost and can be passed to lifecycle.BuildServices
```

A `BootstrapAdapter` is also exported for the pre-ReadIndex bootstrap phase:

```go
boot := raftbackend.NewBootstrapAdapter(adapter)
bootKVSvc := service.NewKVService(boot, shard.ShardKV)
```

---

## Tenant quota usage tracking

`tenant.TenantServicer` includes three methods for tracking per-tenant resource usage alongside the configured limits:

```go
// Increment current usage (enforces limit; returns QuotaExceededError).
IncrementQuotaUsage(ctx, tenantID, quota.ResourceKeys, 1)

// Decrement current usage (clamped to zero, never errors on underflow).
DecrementQuotaUsage(ctx, tenantID, quota.ResourceKeys, 1)

// Read current usage without side effects.
GetQuotaUsage(ctx, tenantID, quota.ResourceKeys)
```

Usage counters are stored in `TenantInfo.Quotas` (the `Current*` fields on `quota.Quotas`) and persisted with each `UpdateQuotas` / `IncrementQuotaUsage` / `DecrementQuotaUsage` call. Enforcement happens inside `IncrementQuotaUsage`: when `current + delta > max` and `max > 0`, a `*tenant.QuotaExceededError` is returned and the counter is not written.

A `max` of `-1` means unlimited; `0` means use the system default, which `IncrementQuotaUsage` does not enforce.
