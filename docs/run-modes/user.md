# Run Modes — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Test reference: `make integration-test IT_FEATURE=run_modes`; coverage row: `test/integration/COVERAGE.md` `[run-modes](../../docs/run-modes/)`.

A qrdb server runs in one of two modes. The mode decides whether there is a
cluster, so it is the answer when a cluster feature "is not there".

## The two modes

**Standalone** — one process, no consensus. Fast, simple, no cluster to
operate. You get the whole data plane: keys and values, batch,
compare-and-swap transactions, **revisions and historical reads, watch,
leases and locks**, indexes, collections, databases, SQL, time series and
vectors. Your application code is the same as against a raft server.

**Raft** — the consensus layer. Everything standalone has, plus what needs a
cluster: replication, cluster membership, rebalance, shard backup/restore and
etcd compatibility. A single-node raft deployment is a one-replica group —
same write path as a cluster, and it scales out cleanly later.

**Run standalone** when one process is enough and you want no cluster to
operate. **Run raft** when you need replicas, or expect to grow into a cluster.

## Which mode am I on?

```bash
qrdb admin capabilities --output json
```

The `mode` field is the answer. The rest of the report is the effective
capability profile.

## Choosing the mode

The mode is a **server** setting. In the daemon's config:

```yaml
mode: raft          # "standalone" | "raft"; absent means raft
```

or on the command line:

```bash
qrdbd start --mode standalone
```

A `--mode` given on the command line wins over the config file's `mode`.

## First run

Standalone, one process, data in `./data`:

```bash
qrdbd start --mode standalone --data-dir ./data
```

Raft, a single-node (one-replica) group:

```bash
qrdbd start --mode raft --data-dir ./data \
  --replica-id 1 --raft-address 127.0.0.1:63001 --peers 1=127.0.0.1:63001
```

`--mode raft`, `--replica-id 1` and `--raft-address 127.0.0.1:63001` are the
defaults. With no `--peers` the server is a single-node group, so
`qrdbd start --data-dir ./data` starts the same single-node raft server.

Or start from a shipped config file:

```bash
qrdbd start --config configs/qrdb-standalone-pebble.yaml   # standalone
qrdbd start --config configs/qrdb.yaml                     # raft, single node
```

Default ports: Raft `63001`, admin/REST `63002`, gRPC `63003`, QUIC `63004`
(off unless `--enable-quic`), MCP `63005` (off unless `--enable-mcp`), Noise
bootstrap `63006`. Authentication is on by default (`--auth-enabled`) and TLS
client authentication defaults to `require_and_verify`; point
`--tls-cert-file`, `--tls-key-file` and `--tls-ca-file` at your certificates.
A start from flags alone also enables the seal barrier, and the daemon waits
for an operator to unseal before it serves traffic.

```bash
qrdbd start --data-dir ./data \
  --tls-ca-file ./tls/ca.crt \
  --tls-cert-file ./tls/node.crt \
  --tls-key-file ./tls/node.key
```

For a full walkthrough from your own certificates, see
[first boot](../firstboot/user.md#walkthrough-one-node-from-your-own-certificates).
For more than one node, see
[a three-node cluster with static peers](../clustering/user.md#start-a-three-node-cluster-with-static-peers).

Then confirm the mode with `qrdb admin capabilities --output json`.

## Common tasks

**Run embedded, in your own process.** Embedded is a deployment shape of
standalone, not a third mode, and it serves watch, leases and locks. Every
embedded call is authorized, so the node needs a service principal with the
permissions the calls use
([Embed QRDB in a Go program](#embed-qrdb-in-a-go-program)):

```go
qrdb.RegisterPermissionRoleGrant("myapp", "lease:grant", "locks:acquire")

n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithServicePrincipal("myapp"))
if err != nil {
	return err
}
defer n.Close()
ctx, err = n.ServiceContext(ctx)
if err != nil {
	return err
}
client := n.Client()

lease, err := client.Lease().LeaseGrant(ctx, 10) // TTL in seconds
lock, err := client.Lock().LockTryLock(ctx, &transport.LockAcquireRequest{
	Key: "scheduler", HolderID: "node-a", TTL: 10,
})
```

**Leader election on a single process.** A lock is a lease: the holder keeps
it alive, and if the process dies the lease expires and the lock is free for
the next holder. On a standalone node the server runs the expiry itself.

**Pick any backend.** The memory, file, pebble and objstore backends all serve
the whole data plane, revisions, watch, leases and locks included. On a
standalone node `storage.backend` chooses it; `pebble` is the default. Keep it
the same for a data directory: a directory holding one backend's store is
refused under another.

**Compile in the optional features you want.** Build tags are the outermost
gate — config cannot switch on something the binary does not contain. SQL,
the MySQL and PostgreSQL protocols, etcd, time series and vectors are built in
by default; `=0` drops one. Full-text search is opt-in:

```bash
make build WITH_QRDB_FTS=1
```

**Turn something off that is compiled in.** Config can narrow, never widen:
`mvcc.enabled`, `watch.enabled` and `lease.enabled` can be set false in either
mode. A call to a service that is off is refused with a typed error that names
the key; the server keeps using the engine itself. Locks need `lease` and
`watch`, and are off when either is.

## Embed QRDB in a Go program

The `sdk/go/node` package runs a node inside your process. Pick the builder for
the mode you want:

| Builder | Use it for |
|---|---|
| `node.NewStandaloneNode` | single-process apps, edge deployments, CLI tools and unit tests |
| `node.NewClusteredNode` | a raft node, alone or as a member of a cluster |

Signatures and the node's methods are in the
[API reference](api.md#go-embedding-the-node-package). The trust model is in
the [architecture](architecture.md#trust-model-of-an-embedded-node).

### A first program

Authentication is on by default, and the embedded client authorizes every call
like a network client. A node therefore needs a service principal: a named
identity whose permissions your program declares. This program starts a
standalone node on the in-memory backend, writes a key and reads it back. It
opens no listener.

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

Rules the program relies on:

- `cfg.Storage.Backend` selects the node store. An empty value means pebble. A
  `cfg.Databases` entry's backend records that database only.
- An in-memory store is never selected implicitly. Set
  `cfg.Storage.Backend = "memory"`.
- On a standalone node every other backend needs `cfg.Raft.DataDir`. An empty
  one fails with a `*node.ConfigError` on field `raft.data_dir`.
- A principal name is at most 64 bytes of lowercase letters, digits, `.`, `_`
  and `-`. It starts with a letter or digit and is not a built-in role name.
- The principal holds exactly the permissions registered for its name when
  `ServiceContext` is called. Register the grants first. There is no implicit
  superuser.
- `ServiceContext` returns `node.ErrNoServicePrincipal` on a node built without
  a principal.
- No network transport accepts the principal on its own authority.

### Keep the data on disk

`DefaultConfig` selects the `pebble` backend, so only the data directory is
needed. This example also serves REST on port 9000:

```go
cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir = "/var/lib/myapp/data"
cfg.Server.AdminPort = 9000
cfg.Protocols.GRPC = false

serverOpts := []server.ServerOption{server.WithServerTLS(tlsConfig)}
n, err := node.NewStandaloneNode(ctx, cfg, serverOpts, node.WithServicePrincipal(principal))
```

`server` is `github.com/jeremyhahn/go-qrdb/sdk/go/server` and `tlsConfig` is your
`*tls.Config`.

`DefaultConfig` enables the REST and gRPC listeners, and every listener is
TLS-only. A node with a listener enabled therefore needs `server.WithServerTLS`,
or `server.WithCeremonyCA` to issue the listener's certificate. Without either,
construction fails with a `*server.TLSUnavailableError` from `pkg/server`. The
node does not read the certificate paths in `cfg` for you. If you want no
listeners, set `cfg.Protocols.REST` and `cfg.Protocols.GRPC` to `false`. In the
examples below, `serverOpts` holds the TLS option.

For the smallest useful embedding, start from
[`sdk/go/examples/leanstandalone`](../../sdk/go/examples/leanstandalone). It is
a complete program: a standalone node on the `file` backend with no listeners, a
service principal, and an entity DAO over `sdk.NewKVStoreAdapter`. Build it with
`-tags codec_json`. What it leaves out of the binary is described in
[the lean standalone embedding](architecture.md#the-lean-standalone-embedding).

### Store Go entities with a DAO

A DAO (`sdk.NewDAO`, `sdk.NewDAOTransactional`) runs over any `sdk.KVStore`. The
entity type needs `EntityID() uint64` and `SetEntityID(uint64)`. Three
constructors give you a store:

| Store | Use it when | Indexes |
|---|---|---|
| `sdk.NewEmbeddedKVStore(storage)` | you own the storage and want no node at all | single-field, unique and compound |
| `server.NewServiceKVStore(kv, index, txn)`, package `sdk/go/server` | you run a node and want the DAO over its services | single-field and unique |
| `client.KVStore()`, or `sdk.NewKVStoreAdapter(client.KV(), client.Index())` | your code talks to a node through a client, with authorization on every call | single-field and unique |

- All three apply a guarded batch all-or-nothing, so `sdk.NewDAOTransactional`
  and `sdk.NewDAOUnitOfWork` work over each of them.
- The service and client stores have no compound indexes. `Find().Where(...)`
  answers a compound lookup by scanning, and `QueryByCompoundIndex` returns
  `sdk.ErrKVIndexUnsupported`.
- The embedded store refuses to index an entity type whose name contains `/`,
  with `sdk.ErrKVIndexUnsupported`. A DAO over it scans for that type.
- The embedded store refuses a guarded batch in which two writes share a unique
  compound tuple, with `sdk.ErrConflict`, and writes nothing.
- On the embedded store, an overwrite with a value that is not a JSON object, or
  that carries none of an index's fields, removes the record's old index entries
  and releases a unique value it held.
- On the service and client stores, a plain overwrite with a value that is not
  JSON keeps the record's old index entries. Write records through the DAO.
- The `qrdb` CLI sees the same records as a DAO over the node. `qrdb kv get`
  reads what the DAO saved. A record written with `qrdb kv put` is found through
  the DAO's unique index and holds its unique value, and `qrdb kv del` frees it.

A DAO with a unique index over your own pebble storage:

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

`sdk` is `github.com/jeremyhahn/go-qrdb/sdk/go` and `sdkstorage` is
`github.com/jeremyhahn/go-qrdb/sdk/go/storage`. `Account` carries `Email string`
with the tag `index:"unique"`.

The same DAO over a running node's services:

```go
svc := n.Services()
store, err := server.NewServiceKVStore(svc.KV, svc.Index, svc.Transaction)
if err != nil {
	return err
}
accounts, err := sdk.NewDAOTransactional(store, "account", func() *Account { return &Account{} })
```

A `NewDAOTransactional` transaction is all-or-nothing. `Commit`, and the
`BatchSave`, `BatchDelete` and `WithTx` helpers, apply every queued save and
delete as one batch. Each `SaveWithCondition` is evaluated before anything is
written, and the batch is guarded on the bytes the condition saw. A refused
commit leaves the store unchanged:

| Refusal | How to test for it |
|---|---|
| a condition failed | `sdk.IsDAOConditionFailed(err)` |
| a record changed after it was evaluated | `sdk.IsDAOTransactionCommitError(err)`, wrapping `sdk.ErrKVNotApplied` |
| a unique value is taken | `sdk.IsErrorCode(err, sdk.ErrConflict)` |
| an ID collision | `*sdk.DAOIDCollisionError` |
| the store has no guarded batches | `*sdk.DAOAtomicBatchUnsupportedError` |

### Encrypt the data with a passphrase

`DefaultConfig` enables the seal with strategy `none`. To key the barrier with a
passphrase, set the strategy and supply the passphrase:

```go
cfg.Seal.Enabled = true
cfg.Seal.Strategy = "passphrase"

n, err := node.NewStandaloneNode(ctx, cfg, serverOpts,
	node.WithServicePrincipal(principal),
	node.WithSealPassphrase(passphrase),
)
```

The barrier is unsealed during construction, and the node store is opened on top
of it.

A node built without the passphrase starts sealed. `node.ServeSealedWindow(ctx, n,
extraOpts...)` then serves the seal endpoints only: barrier status, initialize,
unseal, ceremony and credentials. Supply its TLS in `extraOpts` with
`server.WithServerTLS`. The call returns `nil` once the barrier is unsealed, and at
once on a node that is not sealed. If `ctx` is canceled first it returns
`*server.SealedWindowCanceledError`. Complete the boot with
`n.Unseal(ctx, creds)`.

Hardware-backed seal strategies, barrier key providers and authentication
factors go in through the server options:

```go
n, err := node.NewStandaloneNode(ctx, cfg,
	[]server.ServerOption{
		server.WithServerTLS(tlsConfig),
		server.WithStrategyRegistry(myStrategyRegistry),
		server.WithPINBackend(myTPMPINBackend),
		server.WithFactorRegistry(myFactorRegistry),
	},
	node.WithServicePrincipal(principal),
	node.WithSealPassphrase(passphrase),
)
```

`server.WithBarrierKeyProvider` injects a barrier key provider the same way.

### Run an embedded single-node raft group

One entry in the members map means one replica. It opens no Raft port:

```go
cfg := qrdbconfig.DefaultConfig()
cfg.Raft.DataDir = "/var/lib/myapp/raft"
cfg.Raft.ReplicaID = 1

n, err := node.NewClusteredNode(ctx, cfg,
	map[uint64]string{1: "127.0.0.1:63001"},
	serverOpts,
	node.WithServicePrincipal(principal),
)
```

On its first boot such a node generates a cluster CA and a node certificate in
`cfg.Raft.DataDir`, as `qrdbd` does with no TLS flags, and loads them on every
later boot. The CA key file is removed once the key is in the replicated store.
The node signs the init statement of a raft tenant that unseals automatically
with this identity. An identity that can be neither loaded nor generated fails
construction with `*node.ClusterIdentityError`. Give the node your own identity
with `node.WithRaftMTLS`, `node.WithClusterCAKeyProvider` or
`node.WithClusterCAMaterial` instead. A node with a cluster CA but no node
certificate cannot create a raft tenant that unseals automatically, and refuses
it with `*tenant.InitStatementRequiredError`.

### Run an embedded member of a cluster

```go
members := map[uint64]string{
	1: "192.0.2.1:63001",
	2: "192.0.2.2:63001",
	3: "192.0.2.3:63001",
}
cfg.Raft.RaftAddress = "192.0.2.1:63001"
cfg.Raft.ListenAddress = "0.0.0.0:63001"
cfg.Raft.ReplicaID = 1
// The Raft identities of the OTHER replicas; this node's own is derived
// from its certificate. node.MemberIdentityFromPEM(peerCertPEM) computes one.
cfg.Raft.MemberIdentities = "2=spki:…,3=spki:…"

n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
	node.WithServicePrincipal(principal),
	node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
)
```

More than one member requires the mTLS material and the identity of every other
member. A missing identity, or port 0 in the Raft or listen address, fails with
a `*node.ConfigError`. See
[member identities](../clustering/architecture.md#member-identities).

**Which cluster CA the node has.** With `WithRaftMTLS` alone the node runs on
operator-supplied TLS, as `qrdbd` does with its three `--tls-*-file` flags. The
CA that issued its certificate is its cluster CA, but the node does not hold the
key. Ceremony CSR signing, officer registration and join tokens are refused. To
use them, keep the CA key in an HSM, a TPM or a cloud KMS and inject it:

```go
ca := sdk.CAKeyAdapter{SignerFunc: hsmSigner, CertificateFunc: operatorCACert}
n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
	node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
	node.WithClusterCAKeyProvider(ca), // the cluster CA: never generated, never stored
)
```

`SignerFunc` has the type `func(ctx context.Context) (crypto.Signer, error)` and
`CertificateFunc` the type
`func(ctx context.Context) (*x509.Certificate, error)`. With a provider injected,
CSR join (`cluster_join.enabled`, `cluster_join.listen_host`,
`cluster_join.listen_port`) runs as on `qrdbd`: the node starts the join listener
and mints join tokens into the store that listener reads. The node also records
the identity in its own certificate as admitted, so a join token for its own node
ID is refused. A certificate that names no node identity is not recorded.

The login CA of each tenant is separate. Inject it with
`node.WithCertKeyProviderFactory` (one key per tenant), or replace it whole with
`node.WithCertProvider`. A node given both fails with
`*sdkserver.CertProviderConflictError` (package `sdk/go/server`). See
[certificate authority injection](../certificate-authority/architecture.md#injection).

**Tenant defaults.** A tenant with no quotas or entitlements of its own gets
`tenant.default_quotas` and `tenant.default_entitlements` from the
configuration. `node.WithDefaultTenantEntitlements` overrides the configured
entitlements.

### Reach databases the node holds no replica of

A clustered node holds a replica of only some raft databases. For the embedded
client's call to any other database to be forwarded, configure the identity it
forwards as: a client certificate and key the cluster CA issued for a user of
the tenant.

```go
caller, err := tls.LoadX509KeyPair(callerCertFile, callerKeyFile)
if err != nil {
	return err
}
n, err := node.NewClusteredNode(ctx, cfg, members, serverOpts,
	node.WithRaftMTLS(&node.RaftMTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM}),
	node.WithEmbeddedCaller(caller),
)
```

- The replica authenticates that certificate and authorizes that identity. The
  node never forwards as itself. An expired or revoked certificate stops the
  forwarding.
- Without `WithEmbeddedCaller` such a call fails with
  `*placement.NotAReplicaError` and the replica set.
- `serverOpts` must carry the cluster CA (`server.WithCACertPool`, from
  `pkg/server`) and the node's TLS identity, and the replicas must serve QUIC.
- The node must hold the tenant's key. Enable REST, which serves the key routes.
  When nodes share a host on distinct admin ports, set `auth.peer_admin_urls`.

See [replica forwarding](../replica-forwarding/api.md#embedded).

### Serve on ports the kernel picks

To serve REST and gRPC on free ports without a reservation race, bind the
sockets and hand them over:

```go
restLn, err := net.Listen("tcp", "127.0.0.1:0")
if err != nil {
	return err
}
h3, err := net.ListenPacket("udp", restLn.Addr().String())
if err != nil {
	return err
}
grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
if err != nil {
	return err
}

n, err := node.NewStandaloneNode(ctx, cfg, []server.ServerOption{
	server.WithServerTLS(tlsConfig),
	server.WithRESTListener(restLn),
	server.WithRESTPacketConn(h3), // optional; must share restLn's host and port
	server.WithGRPCListener(grpcLn),
}, node.WithServicePrincipal(principal))
```

The node owns the sockets from then on, and `Node.Close` closes them.
`server.WithQUICPacketConn` and `server.WithMCPListener` do the same for QUIC and
MCP when those protocols are enabled. See
[pre-bound sockets](../api-server/architecture.md#pre-bound-sockets).

### Isolate tenants

`node.WithTenantIsolation()` gives each tenant its own infrastructure. It needs
the seal (`cfg.Seal.Enabled`) and at least one volume pool:

```go
cfg.Seal.Enabled = true
cfg.Seal.Strategy = "passphrase"
cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: "/var/lib/myapp/volumes"}}

n, err := node.NewStandaloneNode(ctx, cfg, serverOpts,
	node.WithServicePrincipal(principal),
	node.WithSealPassphrase(passphrase),
	node.WithTenantIsolation(),
)
```

A pool `Path` is absolute. `Provider` is `"dir"` (the default) or a provider your
program registered.

With isolation on, `EnableEncryption` moves one tenant to a keyed strategy while
the node runs:

```go
scope := sdk.BarrierScope{Kind: sdk.ScopeTenant, TenantID: "acme"}

creds, err := sdk.NewCredentials(ctx, tenantSecret)
if err != nil {
	return err
}

err = n.EnableEncryption(ctx, scope, sdk.MigrationOptions{
	TargetStrategy: sdk.StrategyPassphrase,
	Mechanism:      sdk.MechanismSwap,
	Availability:   sdk.AvailabilityOnline,
	Credentials:    creds,
})
```

The tenant's current strategy must be `StrategyNone` (plaintext) or
`StrategySystemBarrier` (automatic unseal). A tenant already on `passphrase` or
`shamir` cannot be the source. See
[enable encryption on a tenant](../barrier-seal/user.md#embedding-qrdb-enable-encryption-on-a-tenant).

## What survives a restart

Leases do. A lease held when the server stops is still there when it starts
again, with its keys, and gets **one full TTL** from the restart to be renewed.
A holder that is still running renews as usual; a holder that died with the
process loses its keys — and its locks — one TTL after the restart. This is the
same in both modes. Watches do not survive: a consumer reconnects and resumes
from the last revision it saw.

## Troubleshooting

**"requires mode: raft".** The feature needs a cluster: the etcd listener, a
cluster verb (membership, a snapshot, the topology) or rebalance. Shard backup
needs one too; a standalone daemon does not serve
it. Move to raft mode — a single-node raft server is enough — or do without
it.

**etcd is enabled on a database but nothing listens.** On a standalone node
the listener never starts and the log has a warning, `etcd listener did not
follow the database's etcd setting`. Use raft mode.

**A capability reports `false` and you do not know why.** Three possibilities:
it was not compiled in, the run mode forbids it, or config disabled it. Check
the `mode` field, then check how the binary was built. The report cannot tell
you which of the three on its own.

**The daemon refused to start, naming a build tag.** You enabled a wire protocol
whose tag is absent. Rebuild with the tag, or remove the protocol from the
config. This is a deliberately separate check from ordinary config validation,
so config files stay valid independent of how a binary was built.

**The daemon refused to start on a standalone config.** You asked for a
cluster: a `raft.join`, a multi-member `raft.peers` list, or `backend: raft`
on the storage or a database. Remove it, or switch to raft mode.

**`raft.sm_storage` was rejected.** Objstore is a snapshot and backup tier and
is refused as a hot apply path. Use `pebble` (the default), `file` or `memory`.
Note also that `sm_storage` applies only when `sm_type` (or `sm_backend`) is
`disk` or `fast`; every other state machine carries its own storage and
rejects a non-pebble `sm_storage`.

**A restarted raft node has not started serving `/health`.** It is waiting on
its cluster, and its log says on what: every 5 seconds it logs a WARN line,
`startup read still waiting` or `startup still waiting`, naming the step, the
time spent and the last error. A quorum of the cluster has to be running for the
wait to end. A wait that runs out of its budget stops the start with an error
naming the step, and the node can simply be started again.

**Switching modes.** The mode is fixed at composition. Changing it is a restart,
not a runtime operation, and a data directory keeps the mode it was first
started in. The first start records the mode in `<data_dir>/.qrdb-run-mode`. A
later start in the other mode is refused before any store opens, with an error
naming both modes. The two modes keep separate stores and no migration exists
between them, so the remedy is to start with the recorded mode or use a fresh
data directory ([`run_mode.go`](../../pkg/server/lifecycle/run_mode.go)).
