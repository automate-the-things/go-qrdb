# go-qrdb

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> What go-qrdb is, how to build it and how to run a first node.

go-qrdb (QuicRaft DB) is a distributed key-value store with database services
over it. It embeds go-quicraft, a Raft library, and runs embedded in a Go
program, as one standalone node, or as a Raft cluster. Its Go SDK is
[`sdk/go`](sdk/go/). [docs/SPEC.md](docs/SPEC.md) lists every feature with its
requirements and status.

## Install

Build from a clone with the Go version [go.mod](go.mod) names:

```sh
make build
```

This writes the server, `bin/qrdbd`, and the command-line client, `bin/qrdb`.
`make build-server` and `make build-cli` build one of them. `go install` with a
version suffix does not work, because `go.mod` holds a `replace` directive.

Optional features are chosen at build time: `WITH_QRDB_FTS=1` adds full-text
search, and `WITH_QRDB_ETCD=0`, for example, leaves the etcd listener out.

## Quick start

This runs one standalone node on this machine, with its data in `./data`.

1. Start the node:

   ```sh
   bin/qrdbd start --config configs/qrdb-standalone-pebble.yaml
   ```

2. In a second terminal, create the administrator's key and certificate
   request, and two PIN files only you can read:

   ```sh
   umask 077
   openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
     -subj /CN=admin -keyout admin-key.pem -out admin.csr
   printf '%s' '<security officer PIN>' > so.pin
   printf '%s' '<user PIN>' > user.pin
   ```

3. Initialize the node. The first call presents the node's own certificate,
   because no administrator exists yet:

   ```sh
   bin/qrdb --server https://localhost:63002 --ca-file data/ca.pem \
     --cert-file data/node-cert.pem --key-file data/node-key.pem \
     init --passphrase '<passphrase>' --so-pin-file so.pin \
     --user-pin-file user.pin --admin-csr admin.csr
   ```

   Save the certificate printed under `AdminCertPEM` as `admin.pem`. Keep the
   passphrase: it unseals the node.

4. Put a key and get it back:

   ```sh
   qrdb() {
     bin/qrdb --server https://localhost:63002 --ca-file data/ca.pem \
       --cert-file admin.pem --key-file admin-key.pem "$@"
   }
   qrdb kv put greeting hello
   qrdb kv get greeting
   ```

[configs/README.md](configs/README.md) describes the other example
configurations, a three-node cluster among them.
[docs/firstboot/user.md](docs/firstboot/user.md) covers initialization, and
[docs/deployment/user.md](docs/deployment/user.md) covers host requirements.

## Features

Each folder is the documentation of one feature. [docs/README.md](docs/README.md)
is the full index; start with the [glossary](docs/GLOSSARY.md).

### Data plane

| Feature | What it covers |
|---|---|
| [key-value](docs/key-value/) | KV operations, MVCC revisions, consistency levels, write modes, compaction, selective restore |
| [transactions](docs/transactions/) | compare-and-swap transactions, atomic batches, file import |
| [guarded-swap](docs/guarded-swap/) | `sdk.GuardedSwap` — the optimistic compare-and-set loop over the transaction plane |
| [watch](docs/watch/) | change streams, replay from a revision |
| [leases](docs/leases/) | TTL leases and cascade expiry |
| [distributed-locks](docs/distributed-locks/) | locks with fencing tokens, reentrancy |
| [coordination](docs/coordination/) | the SDK coordination surface — lock/lease/CAS/watch, the acknowledged-deadline ownership model |
| [secondary-indexes](docs/secondary-indexes/) | indexes, compound indexes, the query planner, DAO aggregations |
| [full-text-search](docs/full-text-search/) | inverted index, analyzer, tokenizer *(build tag `qrdb_fts`, off in a default build)* |
| [collections](docs/collections/) | document collections and ID strategies |
| [sql](docs/sql/) | MySQL and PostgreSQL wire protocols, relational tables, transactions, privileges |
| [row-locking](docs/row-locking/) | optimistic vs pessimistic SQL concurrency, `FOR UPDATE` / `FOR SHARE`, the replicated lock table, deadlock detection |
| [vectors](docs/vectors/) | vector namespaces, k-NN and hybrid search, index maintenance *(`qrdb_vector`)* |
| [time-series](docs/time-series/) | metrics, tags, aggregation, retention *(`qrdb_ts`)* |
| [embeddings](docs/embeddings/) | text→vector provider proxy with caching |
| [rag](docs/rag/) | chunking, ingestion, semantic retrieval |
| [etcd-compatibility](docs/etcd-compatibility/) | per-database etcd v3 endpoints: `Range`, `DeleteRange`, `Put`, `Txn`, leases, and what is tested of the Kubernetes request patterns *(`qrdb_etcd`)* |
| [etcd-watch](docs/etcd-watch/) | `Watch` semantics of the etcd listener: key ranges, previous values, filters, progress, replay *(`qrdb_etcd`)* |
| [etcd-status](docs/etcd-status/) | the `Status` RPC of the etcd listener *(`qrdb_etcd`)* |

### Storage and operations

| Feature | What it covers |
|---|---|
| [databases](docs/databases/) | multi-database lifecycle, per-database protocol, raft and barrier config |
| [storage-engines](docs/storage-engines/) | the `Engine` interface, file/memory/pebble/namespace, objstore; the object-storage LSM design *(partly built, see [the decision record](docs/decisions/object-storage-lsm.md))* |
| [volume-pools](docs/volume-pools/) | named volume pools: per-node mounts, tenant placement, entitlements and capacity, management, the `VolumeProvider` seam |
| [sqlite-vfs](docs/sqlite-vfs/) | *(partly built)* qrdb as a drop-in SQLite storage backend through a custom VFS: tier 1 (Go library on `modernc.org/sqlite`) and the restore hook are built, see [user.md](docs/sqlite-vfs/user.md); the server constructing a Store for a remote caller is not; design in `architecture.md` |
| [backup-restore](docs/backup-restore/) | shard snapshots, verification, selective restore |
| [clustering](docs/clustering/) | peer discovery, cluster formation, membership, node admin, rebalance |
| [serving-set-placement](docs/serving-set-placement/) | *(in progress)* a tenant's signed placement policy: which nodes may hold its Raft groups |
| [async-replica](docs/async-replica/) | *(in progress)* an asynchronous replica of a tenant database by change shipping, with bounded lag and fenced promotion (`pkg/replica`) |
| [cluster-verification](docs/cluster-verification/) | what "Raft clustering and storage proven" means: the gate and exit criteria, workload, ledger, history, nemesis faults, the soak and its evidence bundle, `make cluster-proof` |
| [rolling-upgrades](docs/rolling-upgrades/) | *(in progress)* mixed-version rolling upgrades between adjacent releases: wire-version negotiation, version-gap refusal, the cross-release compatibility test plan |
| [run-modes](docs/run-modes/) | standalone vs raft, the three capability gates |
| [capabilities](docs/capabilities/) | the effective runtime feature profile: build tags, run mode and configuration |
| [configuration](docs/configuration/) | load order, validation, the flag/YAML mapping |
| [deployment](docs/deployment/) | host requirements — locked memory, container and systemd caps, the listener and firewall table |
| [release](docs/release/) | cutting a release: `make release-alpha`, VERSION as the release record, lockstep module tags, the Release workflow's post-publish validation |
| [api-server](docs/api-server/) | the unified multi-protocol server and the `ServiceModule` seam |
| [plugin-lock](docs/plugin-lock/) | `plugins.lock`: the plugins a distribution is built with, pinned by version and digest, and the build check that compares it with `go.mod` and `go.sum` |
| [replica-forwarding](docs/replica-forwarding/) | a node that holds no replica of a database forwards the request to its replica leader, on the caller's behalf, on REST, gRPC, the Unix socket, QUIC, MCP and embedded; streams are refused, not forwarded |

### Security and identity

| Feature | What it covers |
|---|---|
| [barrier-seal](docs/barrier-seal/) | the at-rest barrier, strategies, the strategy registry, enable-encryption |
| [shamir-custody](docs/shamir-custody/) | Security Officers, M-of-N shares, rekey, recovery keys, root tokens |
| [ceremony](docs/ceremony/) | the initialization ceremony state machine and share lifecycle |
| [firstboot](docs/firstboot/) | system tenant, built-in roles, the platform admin, admin credential paths |
| [firstboot-seed](docs/firstboot-seed/) | a signed seed applied once at first boot: tenants, their first Admins, roles, assignments and databases |
| [trust-bootstrap](docs/trust-bootstrap/) | client-side CA trust establishment *(command shape only — see its docs)* |
| [certificate-authority](docs/certificate-authority/) | client certificate issuance, export, revocation |
| [trust-anchors](docs/trust-anchors/) | per-tenant registered CA certificates for bring-your-own certificate enrollment |
| [credentials](docs/credentials/) | named credentials, versioned rotation, secret resolution |
| [key-wrapping](docs/key-wrapping/) | the KEK provider seam (`keywrap.Provider`), the software implementation, the registry, backup's envelope encryption |
| [tenant-dek](docs/tenant-dek/) | the per-tenant versioned data encryption keyring: encrypt, decrypt, rewrap, rotate, retire |
| [identity-rbac](docs/identity-rbac/) | users, roles, the permission vocabulary, the RBAC PDP |
| [auth-factors](docs/auth-factors/) | the `Factor` framework, the N-factor model, PIN custody |
| [audit](docs/audit/) | compliance-grade audit logging and query |
| [rate-limit](docs/rate-limit/) | per-permission request throttling, enforced identically across every transport |
| [attested-caller](docs/attested-caller/) | the attested-caller gate: admit a gated operation only from a peer whose measured state is currently acceptable |
| [multi-tenancy](docs/multi-tenancy/) | the isolation ladder, quotas, entitlements, per-tenant barriers; a home store for every isolated tenant; strict tenant isolation *(in progress)* |

### Interfaces

| Feature | What it covers |
|---|---|
| [qrdb-console](https://github.com/automate-the-things/qrdb-console) | the Wails desktop application *(build tag `desktop`)* |
| [typescript-sdk](docs/typescript-sdk/) | the `@qrdb/sdk` TypeScript client package, REST/Wails transports, typed errors, and contract tests |

Reference folders: [decisions/](docs/decisions/) holds the design decision
records, [plans/](docs/plans/) the implementation plans, and
[reference/](docs/reference/) copies of the standards the code implements.

## License

go-qrdb is dual-licensed: under the
[GNU Affero General Public License v3.0](LICENSE) (AGPL-3.0), or under a
[commercial license](LICENSE-COMMERCIAL.md). The notices of third-party
components are in [NOTICE](NOTICE).
