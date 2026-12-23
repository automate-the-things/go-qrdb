# Embedding QRDB

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

QRDB embeds in a Go program through the `sdk/go/node` package. Two builders cover the common deployment shapes:

| Builder | Description |
|---|---|
| `NewStandaloneNode` | Engine-direct (no Raft). Suits single-process apps, edge deployments, CLI tools and unit tests. Uses `pkg/backend.LocalBackend`. |
| `NewClusteredNode` | Full Raft consensus through `go-quicraft`. Suits multi-node HA clusters. Uses `pkg/backend/raft.HostAdapter`. |

Signatures:

```go
func NewStandaloneNode(ctx context.Context, cfg *config.Config,
    serverOpts []server.ServerOption, nodeOpts ...node.NodeOption) (*node.Node, error)

func NewClusteredNode(ctx context.Context, cfg *config.Config, members map[uint64]string,
    serverOpts []server.ServerOption, nodeOpts ...node.NodeOption) (*node.Node, error)
```

`config` is `github.com/jeremyhahn/go-qrdb/pkg/config`. `server.ServerOption` is the `pkg/server` option type; `sdk/go/server` re-exports it as an alias.

Both builders return a `*node.Node`. Its main methods:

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

// Close tears down all resources in reverse order. It blocks until an
// in-flight Unseal boot or system EnableEncryption finishes, and is
// idempotent; Unseal and EnableEncryption after Close return ErrNodeClosed.
func (n *Node) Close() error
```

The full exported surface is pinned in `sdk/go/internal/apisurface/testdata/exported_api.golden`.

---

## First run

Auth is on by default, and the embedded client authorizes every call like a network client. A node therefore needs a service principal: a named identity whose permissions the host declares. The program below starts a standalone node on the in-memory backend, writes a key and reads it back. It opens no listener.

```go
package main

import (
	"context"
	"fmt"
	"log"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	qrdb "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

const principal = "myapp"

func main() {
	ctx := context.Background()

	// Declare what the principal may do. Every call is authorized against these grants.
	qrdb.RegisterPermissionRoleGrant(principal, "kv:put", "kv:get")

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = ""
	cfg.Storage.Backend = "memory" // opt in to an ephemeral store
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: "memory"}}
	cfg.Protocols.REST = false // no network listeners
	cfg.Protocols.GRPC = false

	n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithServicePrincipal(principal))
	if err != nil {
		log.Fatal(err)
	}
	defer n.Close()

	// Bind the principal to the context used for embedded calls.
	ctx, err = n.ServiceContext(ctx)
	if err != nil {
		log.Fatal(err)
	}

	kv := n.Client().KV()
	if err := kv.Put(ctx, "greeting", []byte("hello")); err != nil {
		log.Fatal(err)
	}
	val, err := kv.Get(ctx, "greeting")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(val))
}
```

Rules the example relies on:

- `storage.backend` (`cfg.Storage.Backend`) selects the node store. An empty value means PebbleDB. A `cfg.Databases` entry's backend records that database only and never selects the node store.
- An in-memory store is never selected implicitly. Set `cfg.Storage.Backend = "memory"`.
- Every other backend requires `cfg.Raft.DataDir`. An empty data directory fails with a `*node.ConfigError` on field `raft.data_dir`.
- `WithServicePrincipal(name)` takes a lowercase name of letters, digits, `.`, `_` and `-`, at most 64 bytes, that is not a built-in role name. `ServiceContext` returns `node.ErrNoServicePrincipal` on a node built without one.
- The principal holds exactly the permissions registered for its name with `RegisterPermissionRoleGrant` at the moment of the call. There is no implicit superuser.
- No network transport accepts the principal on its own authority.
- With auth disabled (`cfg.Auth.Enabled` set to false) there is no middleware and the embedded transport admits every call.

---

## Trust model

**The embedded transport (`n.Client()`) authorizes through the same `AuthMiddleware` as the network transports.** The node builds one `AuthMiddleware` and hands that instance to the server and to the embedded transport alike (`n.AuthMiddleware()` returns it). An in-process call is checked against the identity its context carries, under the same `pkg/permission` entry that REST, gRPC, QUIC, Unix and MCP apply to the same operation.

**A handler on a node listener verifies a client certificate through the node.** `n.IssuerVerifier()` returns the node's dynamic client-auth trust pool, the one its mTLS authenticator verifies against. `sdk.ResolveVerifiedChains(ctx, state, verifier)` returns the chain it verified, which a connection the pool admitted does not carry in `VerifiedChains` (see [identity-rbac/api.md](identity-rbac/api.md)).

**The service handles (`n.Services()`, `n.AdminService()`) are a fully trusted, in-process surface with no authorization of their own.** Every transport, embedded included, enforces permissions in its own handler or middleware layer, in front of the same service methods the service handles expose directly. A service method such as `AdminService.AddMember` or `AdminService.MintJoinToken` performs no permission check of its own. An embedding Go process calling `n.Services()` is its own admission control, the same way a library call does not re-authenticate its caller.

**The desktop webview is the operator's own local UI.** Ordinary cluster admin verbs (`addMember`, `removeMember`, `setNodeCompaction` and their siblings) may stay wired through it.

**A secret-bearing output is never returned through the webview.** The rule is about what a response carries, not which verb it names. The one such output is `admin.mintJoinToken`'s minted token, a credential that admits a new node to the whole cluster (`ScopeCross`; see [clustering/architecture.md](clustering/architecture.md)). `admin.mintJoinToken` in `sdk/typescript/src/wails.ts` throws `NotImplementedError`, and `AdminBinding` has no method for it. A token minted there would sit in the webview's JavaScript heap, on a surface that renders content the desktop process does not fully control.

A desktop or other local-UI surface that needs to mint a join token needs a narrower, dedicated binding that keeps the token off the webview's JavaScript, such as one that writes it to a file the operator copies by hand.

---

## Standalone node

A standalone node is engine-direct. Writes apply immediately to an MVCC engine over an in-memory or on-disk storage backend under a `LocalBackend` (`lifecycle.NewLocalEngine`). No quicraft host is created, no `StartShard` is called, and no Raft WAL or nodehost directory is written.

### On disk (PebbleDB backend)

```go
cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir = "/var/lib/myapp/data"
cfg.Protocols.REST = true
cfg.Server.AdminPort = 9000

n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithServicePrincipal(principal))
```

`DefaultConfig` selects the `pebble` backend, so only the data directory is needed.

### On disk, lean (file backend, DAO)

`sdk/go/examples/leanstandalone` is a complete, runnable program for the smallest useful embedding:

- a standalone node on the `file` backend (`cfg.Storage.Backend = "file"` and `cfg.Databases[0].Backend = "file"`) with no listeners;
- an application service principal (`node.WithServicePrincipal` plus `sdk.RegisterPermissionRoleGrant`), so calls over `n.Client()` are authorized;
- an entity DAO over `sdk.NewKVStoreAdapter`.

Build it with `-tags codec_json`.

The example is the fixture of the lean-standalone build gate ([run-modes/architecture.md](run-modes/architecture.md#the-lean-standalone-embedding)). That gate holds such an embedding to a dependency graph without the Raft host, PebbleDB, the network API servers or the unused feature packages.

### DAO stores over your own storage or the node's services

A DAO (`sdk.NewDAO`, `sdk.NewDAOTransactional`) runs over any `sdk.KVStore`. The entity type needs `EntityID() uint64` and `SetEntityID(uint64)`. Three constructors give you a store:

| Store | Use it when | Indexes it maintains | Guarded batches |
|---|---|---|---|
| `sdk.NewEmbeddedKVStore(storage.Storage)` | you own the storage (for example `sdkstorage.NewPebbleStorage`) and want no node at all | single-field and unique indexes, and compound indexes (`sdk.CompoundIndexDef`), updated on every write; a non-JSON or field-less overwrite removes the record's old entries | yes: `PutAllIfAllUnchanged` applies the batch as one KV-engine transaction, all-or-nothing, with the unique check and index updates of the same step (a unique conflict is `ErrConflict`; two writes of one batch sharing a unique compound tuple are refused too), so `NewDAOTransactional` and `sdk.NewDAOUnitOfWork` work over it |
| `server.NewServiceKVStore(kv, index, txn)` (package `sdk/go/server`) | you run a node and want the DAO over its services, `n.Services().KV`, `.Index` and `.Transaction` | single-field and unique indexes. Compound definitions are refused with `sdk.ErrKVIndexUnsupported`: the query builder (`Find().Where(...)`) answers compound-field lookups by scanning, and a named compound-index query (`QueryByCompoundIndex`) returns that error | yes: `PutAllIfAllUnchanged` applies a batch all-or-nothing, so `NewDAOTransactional` and `sdk.NewDAOUnitOfWork` work over it |
| `client.KVStore()`, or `sdk.NewKVStoreAdapter(client.KV(), client.Index())` (returns `(sdk.KVStore, error)`) | your code talks to a node through a client (`n.Client()` or a remote transport), with authorization on every call | the node's single-field and unique indexes, through the client; a named compound-index query returns `sdk.ErrKVIndexUnsupported`, as on the service store | yes: `PutAllIfAllUnchanged` sends the batch to the node as one guarded transaction, all-or-nothing (`kvstore_adapter_guarded_batch_test.go`), so `NewDAOTransactional` and `sdk.NewDAOUnitOfWork` work over it |

On the service and client stores, a plain non-JSON overwrite keeps the record's old index entries. Store JSON objects through a DAO.

The embedded store refuses to index a nested entity type (an entity type containing `/`) with `sdk.ErrKVIndexUnsupported`, so a DAO over it scans for that type instead.

All three stores give a DAO the same results for save, get, list, index lookup, unique refusal, a unique value moved from one entity to another, and delete. In `sdk/go/conformance`, `TestDAOStoreParity` checks the service store against the embedded store on a standalone node and on a single-node raft group, and `TestDAOStoreParity_ClientStore` runs the same table over the client store on REST, gRPC, QUIC, MCP, Unix and the embedded transport. The only difference either allows is the named compound-index query: the embedded store answers it, and the service and client stores return `sdk.ErrKVIndexUnsupported`. The table also runs a unit of work of two saves, a guarded batch whose stale guard is refused and writes nothing, and a guarded batch refused on a unique conflict that writes nothing, with the same outcome on all three stores. Only the embedded store types that refusal as `ErrConflict`; the service and client stores refuse it with their own error.

`TestDAOClientStore_CLI_PerProtocol` (`test/integration`) shows that a DAO over each of REST, gRPC, QUIC, MCP and Unix and the `qrdb` CLI on the same transport see the same records. A DAO save is read by `qrdb kv get`. A `qrdb kv put` is found through the DAO's unique index and holds its unique value. A `qrdb kv del` is seen by the DAO and frees the value. A unit of work committed through the client store is read back by `qrdb kv get`.

A `NewDAOTransactional` transaction is all-or-nothing. `Commit`, and the `dao.BatchSave`, `dao.BatchDelete` and `dao.WithTx` helpers built on it, apply every queued save and delete as one `PutAllIfAllUnchanged` batch, the path `sdk.NewDAOUnitOfWork` uses. Every `SaveWithCondition` is evaluated before anything is written, and the batch is guarded on the exact bytes (or absence) the condition saw, so a record changed after evaluation refuses the whole commit. The refusals are:

- a failed condition (`sdk.IsDAOConditionFailed`);
- a guard that no longer holds (`sdk.IsDAOTransactionCommitError` wrapping `sdk.ErrKVNotApplied`);
- an ID collision (`*sdk.DAOIDCollisionError`);
- a store without `sdk.MultiGuardedBatchKVStore` (`*sdk.DAOAtomicBatchUnsupportedError`; there is no one-op-at-a-time fallback).

Each leaves the store unchanged. The `TestTransactional_*` cases in `sdk/go/conformance` check this over the embedded store and the service store on a standalone node and on a single-node raft group.

A DAO with a unique index over your own Pebble storage (`ExampleNewEmbeddedKVStore` in `sdk/go/example_dao_stores_test.go`, compiled and run by `go test`):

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

`sdkstorage` is `github.com/jeremyhahn/go-qrdb/sdk/go/storage`. `Account` carries `Email string` with the tag `index:"unique"`.

To build the same DAO over a running node's services:

```go
svc := n.Services()
store, err := server.NewServiceKVStore(svc.KV, svc.Index, svc.Transaction)
if err != nil {
	return err
}
accounts, err := sdk.NewDAOTransactional(store, "account", func() *Account { return &Account{} })
```

### Injecting hardware crypto options

`serverOpts` is forwarded to `server.New`. Pass `server.WithStrategyRegistry`, `server.WithBarrierKeyProvider`, `server.WithPINBackend` and `server.WithFactorRegistry` here so hardware-backed seal strategies, barrier key providers and authentication factors are wired in at composition time. The builders forward the registry and the provider into the tenant service before `server.New` runs.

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

`DefaultConfig` sets `cfg.Seal.Enabled = true` with strategy `none`. To key the barrier with a passphrase, set the strategy and supply the passphrase through `WithSealPassphrase`:

```go
cfg.Seal.Enabled  = true
cfg.Seal.Strategy = "passphrase"

n, err := node.NewStandaloneNode(ctx, cfg, nil,
    node.WithSealPassphrase([]byte("admin-secret")),
)
```

The barrier is unsealed during construction. The data-plane PebbleDB is opened on top of `pkg/seal/encfs`, so all on-disk data is encrypted at rest.

A node built in the sealed state can serve the pre-boot sealed-window listener with `node.ServeSealedWindow(ctx, n, extraOpts...)`. The listener exposes only the seal endpoints (barrier status, initialize, unseal, ceremony, credentials). The call blocks until the barrier is unsealed or `ctx` is canceled, and returns `nil` at once on a node that is not sealed. Complete the boot afterwards with `n.Unseal(ctx, creds)`.

---

## Clustered node

A clustered node creates a `quicraft.Host`, starts the system KV shard with a subsystem-aware MVCC state machine factory (lessor, watch hub, time series), and wraps the host with `pkg/backend/raft.HostAdapter` to satisfy `service.Host`.

### Single-node cluster (no transport)

A single-entry `members` map selects `quicraft.WithoutTransport()`, so no QUIC port is needed:

```go
cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir   = "/var/lib/myapp/raft"
cfg.Raft.ReplicaID = 1
cfg.Protocols.REST = true

n, err := node.NewClusteredNode(ctx, cfg,
    map[uint64]string{1: "127.0.0.1:63001"},
    nil,
)
```

The embedded node carries the same node identity and platform-init signer as a `qrdbd` node, through the same composition. A single-node cluster handed no identity (no `WithRaftMTLS`, `WithClusterCAKeyProvider` or `WithClusterCAMaterial`) issues its own the way `qrdbd` does with no TLS flags. On the first boot it generates a cluster CA and a node certificate naming its Raft address into `cfg.Raft.DataDir`, and loads them from there on every boot after. The CA key leaves the disk once it is in the replicated store.

The platform signs a raft tenant's auto-unseal init statement with that identity, so such a tenant can be created on the node. A node given the cluster CA but no node certificate has no signer and refuses that create with `*tenant.InitStatementRequiredError`. An identity that can be neither loaded nor generated fails construction with `*node.ClusterIdentityError`.

### Multi-node cluster

```go
members := map[uint64]string{
    1: "192.0.2.1:63001",
    2: "192.0.2.2:63001",
    3: "192.0.2.3:63001",
}
cfg.Raft.RaftAddress   = "192.0.2.1:63001"
cfg.Raft.ListenAddress = "0.0.0.0:63001"
cfg.Raft.ReplicaID     = 1
// The Raft identities of the OTHER replicas; this node's own is derived
// from its certificate. node.MemberIdentityFromPEM(peerCertPEM) computes one.
cfg.Raft.MemberIdentities = "2=spki:…,3=spki:…"

n, err := node.NewClusteredNode(ctx, cfg, members, nil,
    node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
)
```

A multi-node Raft transport requires mTLS material (`WithRaftMTLS`) and the member identities. go-quicraft admits a member by its identity alone, and a founding node missing one is refused at start. See [clustering/architecture.md](clustering/architecture.md#member-identities). The Raft address cannot use port 0.

A node handed its cluster identity with `WithRaftMTLS` and no cluster CA key of its own (neither `WithClusterCAKeyProvider` nor `WithClusterCAMaterial`) runs on operator-supplied TLS, as `qrdbd` does with `--tls-ca-file`, `--tls-cert-file` and `--tls-key-file`. It holds no self-issued cluster CA, and the CA its identity was issued under is its cluster CA, the anchor that decides which peers may forward on a caller's behalf and which certificates authenticate for any tenant. Verbs that sign with the cluster CA (ceremony CSR signing, officer registration, join tokens) refuse on such a node, as on a BYO-TLS `qrdbd` node. Give the node a cluster CA key to use them.

#### Injecting the cluster CA key

An embedder that keeps the cluster CA's key in an HSM, a TPM or a cloud KMS injects it as a `cakey.Provider`. `cakey.Adapter` wraps any signer. The node signs with it, as `qrdbd` and `pkg/server` do:

```go
ca := sdk.CAKeyAdapter{SignerFunc: hsmSigner, CertificateFunc: operatorCACert}
n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
    node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
    node.WithClusterCAKeyProvider(ca), // the cluster CA: never generated, never stored
)
```

`SignerFunc` has the type `func(ctx context.Context) (crypto.Signer, error)` and `CertificateFunc` the type `func(ctx context.Context) (*x509.Certificate, error)`. `sdk.CAKeyAdapter`, `sdk.CAKeyProvider` and `sdk.CAKeyProviderFactory` are the `pkg/cakey` types, re-exported, so an embedder imports only `sdk/go/...`.

With a provider injected, the node is no longer BYO-TLS. Its cluster CA is the provider's certificate, CSR signing and officer registration sign with it, and member-side CSR join (`cluster_join.enabled`, `cluster_join.listen_host`, `cluster_join.listen_port`) runs as on `qrdbd`: the node records its own join identity as admitted, starts the join listener, and serves the join-token verb from the same store.

The per-tenant login CA is injected separately, through `node.WithCertKeyProviderFactory` (one key per tenant). An embedder that runs its own login CA, for example one that publishes CRLs and answers OCSP, replaces it whole with `node.WithCertProvider`. The two are mutually exclusive, and a node given both fails to build with `*sdkserver.CertProviderConflictError` (package `sdk/go/server`). See [certificate-authority/architecture.md](certificate-authority/architecture.md#injection).

#### Tenant defaults

A tenant with no quotas or entitlements of its own gets the configuration's `tenant.default_quotas` and `tenant.default_entitlements`, read as `qrdbd` reads them. `node.WithDefaultTenantEntitlements(*quota.Entitlements)` overrides the configured entitlements.

### Forwarding the client's calls to a replica

A clustered node holds a replica of only some raft databases. Its embedded client presents no credential. For that client's call to a database the node holds no replica of to be forwarded, configure the identity it forwards as: a client certificate and key the cluster CA issued for a user of the tenant.

```go
caller, err := tls.LoadX509KeyPair(callerCertFile, callerKeyFile)
n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
    node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
    node.WithEmbeddedCaller(caller),
)
```

Every forward authenticates that certificate as the node's QUIC listener authenticates a client's, and the replica authorizes that identity. The node must hold the tenant's key: a clustered embedded node takes part in the cluster's tenant key transport as `qrdbd` does, so enable REST (the key routes) and, when nodes share a host on distinct admin ports, set `auth.peer_admin_urls`.

Without `WithEmbeddedCaller`, such a call fails with `*placement.NotAReplicaError` and the replica set. The node never forwards as itself. `serverOpts` must carry the cluster CA (`server.WithCACertPool`, from `pkg/server`) and the node's TLS identity, and the replicas must serve QUIC. See [replica-forwarding/api.md](replica-forwarding/api.md#embedded).

### Pre-bound listeners

To serve REST and gRPC on kernel-assigned ports without a reservation race, bind the sockets and hand them over in `serverOpts`:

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

The node owns the sockets from then on. Every server it builds, including the one an in-process encryption migration rebuilds, serves on them, and `Node.Close` closes them. `server.WithQUICPacketConn` and `server.WithMCPListener` do the same for the QUIC transport and MCP when those protocols are enabled. See [api-server/architecture.md](api-server/architecture.md#pre-bound-sockets).

---

## Daemon-only concerns

The builders do not provide the concerns below. They remain in `cmd/qrdbd`. An embedder that wants them passes the matching `server.ServerOption` in `serverOpts`.

| Concern | How the daemon handles it |
|---|---|
| Leader forwarding | `server.WithLeaderForwarding(registry)` (`pkg/server`) |
| SIGHUP TLS reload | A `signal.Notify` goroutine calling `CertReloader.Reload()` (`cmd/qrdbd/cert_reload.go`) |
| Sealed-window listener | `lifecycle.BuildSealServicesOnly` plus `awaitUnseal` before node initialization. An embedder uses `node.ServeSealedWindow`. |
| Audit file logger | `server.WithAuditLogger(...)` |

---

## Per-tenant infrastructure and enable-encryption

The daemon (`cmd/qrdbd`) and the embedded node (`sdk/go/node`) are sibling composition roots over the shared `pkg/server` core. Both wire the per-tenant infrastructure (tenant host registry, Raft backend factory, shard reconciler) through `server.BuildTenantInfra`.

To opt in to per-tenant features on an embedded node, use `node.WithTenantIsolation()`. It requires the seal barrier (`cfg.Seal.Enabled`) and at least one volume pool (`cfg.Storage.VolumePools`):

```go
cfg.Seal.Enabled  = true
cfg.Seal.Strategy = "passphrase"
cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: "/var/lib/myapp/volumes"}}

n, err := node.NewStandaloneNode(ctx, cfg, nil,
    node.WithSealPassphrase([]byte("admin-secret")),
    node.WithTenantIsolation(),
)
```

A pool `Path` must be absolute. `VolumePoolConfig` also has a `Provider` field: `"dir"` (default) or a provider registered by composition.

The barrier is unsealed during construction. All on-disk data is encrypted at rest through the storage barrier.

#### The Raft WAL

A sealed clustered node writes its Raft WAL under the same system barrier, through `database.NewRaftWAL`, the code path `qrdbd` uses:

| Posture | WAL |
|---|---|
| Seal disabled | written `WithoutEncryption` (plaintext, like every other byte) |
| Sealed, single- or multi-member, system protection encrypting or `none` | the multiplex: shared system-barrier WAL plus per-tenant dedicated WALs for `dedicated_wal` databases; under protection `none` it encrypts once encryption is enabled |

The WAL directory records its format in `<data-dir>/wal/.qrdb-wal-format`. A WAL written `WithoutEncryption` is refused, not converted, under a sealed node: unsealing the node over it fails with `*database.RaftWALFormatError`. Start the node from an empty WAL directory, and a cluster replica re-syncs from its peers.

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

Both `StrategyNone` (plaintext) and `StrategySystemBarrier` (auto-unseal) are valid migration sources. User-credential strategies (`passphrase`, `shamir`) are not eligible sources. The embedded node recycles the tenant's dedicated Raft host in-process with no data loss. See [seal/enabling-encryption.md](seal/enabling-encryption.md).

---

## Exported HostAdapter

`pkg/backend/raft.HostAdapter` wraps `*quicraft.Host` to satisfy `service.Host` (the data host) and `raftadmin.Host` (the Raft-admin host), together `service.AdminHost`. Embedders that build their own quicraft host, for custom shard topologies, can use it directly:

```go
import raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"

adapter := raftbackend.New(myQuicraftHost) // func New(h *quicraft.Host, opts ...Option) *HostAdapter
// adapter satisfies service.AdminHost and can be passed to lifecycle.BuildServices
```

A `BootstrapAdapter` is also exported for the pre-ReadIndex bootstrap phase:

```go
boot := raftbackend.NewBootstrapAdapter(adapter)
bootKVSvc := service.NewKVService(boot, shard.ShardKV)
```

---

## Tenant quota usage tracking

`tenant.TenantServicer` has three methods for tracking per-tenant resource usage alongside the configured limits:

```go
// Increment current usage (enforces limit; returns *tenant.QuotaExceededError).
IncrementQuotaUsage(ctx, tenantID, quota.ResourceKeys, 1) (*tenant.TenantInfo, error)

// Decrement current usage (clamped to zero, never errors on underflow).
DecrementQuotaUsage(ctx, tenantID, quota.ResourceKeys, 1) (*tenant.TenantInfo, error)

// Read current usage without side effects.
GetQuotaUsage(ctx, tenantID, quota.ResourceKeys) (int64, error)
```

Usage counters are stored in `TenantInfo.Quotas` (the `Current*` fields on `quota.Quotas`) and persisted with each `UpdateQuotas`, `IncrementQuotaUsage` and `DecrementQuotaUsage` call. Enforcement happens inside `IncrementQuotaUsage`: when `current + delta > max` and `max > 0`, a `*tenant.QuotaExceededError` is returned and the counter is not written.

A `max` of `-1` means unlimited. `0` means use the system default, which `IncrementQuotaUsage` does not enforce.
