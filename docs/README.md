# QRDB Documentation

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> Index of the documentation tree.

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

![QuicRaft DB Logo](../assets/logo.svg)

> **Start with the [Glossary](GLOSSARY.md)** — the standard terminology for run
> modes, storage backends, state machines and engines. These terms are easy to
> conflate and every other document assumes the glossary's usage.

## How this documentation is organised

A feature has a folder, `docs/<feature>/`. It holds any of these files, each
only when there is something to say:

```
docs/<feature>/
    architecture.md     design, component boundaries, data flow, rejected alternatives
    engineering.md      implementation contracts, invariants, errors, tests
    cli.md              every verb and flag, with examples
    api.md              every capability, on every transport
    user.md             task-oriented usage
```

To use a feature, start with its `user.md`. To change one, read its row in
[SPEC.md](SPEC.md) and then its folder before you read the code. SPEC.md holds
the requirements and the status of each feature; the folder holds the detail.
For a feature that is built, a document that contradicts the code is wrong and
gets fixed.

## Features

### Data plane

| Feature | What it covers |
|---|---|
| [key-value](key-value/) | KV operations, MVCC revisions, consistency levels, write modes, compaction, selective restore |
| [transactions](transactions/) | compare-and-swap transactions, atomic batches, file import |
| [guarded-swap](guarded-swap/) | `sdk.GuardedSwap` — the optimistic compare-and-set loop over the transaction plane |
| [watch](watch/) | change streams, replay from a revision |
| [leases](leases/) | TTL leases and cascade expiry |
| [distributed-locks](distributed-locks/) | locks with fencing tokens, reentrancy |
| [coordination](coordination/) | the SDK coordination surface — lock/lease/CAS/watch, the acknowledged-deadline ownership model |
| [secondary-indexes](secondary-indexes/) | indexes, compound indexes, the query planner, DAO aggregations |
| [full-text-search](full-text-search/) | inverted index, analyzer, tokenizer *(build tag `qrdb_fts`, off in a default build)* |
| [collections](collections/) | document collections and ID strategies |
| [sql](sql/) | MySQL and PostgreSQL wire protocols, relational tables, transactions, privileges |
| [row-locking](row-locking/) | optimistic vs pessimistic SQL concurrency, `FOR UPDATE` / `FOR SHARE`, the replicated lock table, deadlock detection |
| [vectors](vectors/) | vector namespaces, k-NN and hybrid search, index maintenance *(`qrdb_vector`)* |
| [time-series](time-series/) | metrics, tags, aggregation, retention *(`qrdb_ts`)* |
| [embeddings](embeddings/) | text→vector provider proxy with caching *(`qrdb_vector`)* |
| [rag](rag/) | chunking, ingestion, semantic retrieval *(`qrdb_vector`)* |
| [etcd-compatibility](etcd-compatibility/) | per-database etcd v3 endpoints: `Range`, `DeleteRange`, `Put`, `Txn`, `Compact`, leases, and what is tested of the Kubernetes request patterns *(`qrdb_etcd`)* |
| [etcd-watch](etcd-watch/) | `Watch` semantics of the etcd listener: key ranges, previous values, filters, progress, replay *(`qrdb_etcd`)* |
| [etcd-status](etcd-status/) | the `Status` and `MemberList` RPCs of the etcd listener *(`qrdb_etcd`)* |

### Storage and operations

| Feature | What it covers |
|---|---|
| [databases](databases/) | multi-database lifecycle, per-database protocol, raft and barrier config, verifiable logs (`qrdb vlog`, build tag `qrdb_vlog`) |
| [storage-engines](storage-engines/) | the `Engine` interface, file/memory/pebble/namespace, objstore; the object-storage LSM design *(partly built, see [the decision record](decisions/object-storage-lsm.md))* |
| [volume-pools](volume-pools/) | named volume pools: per-node mounts, tenant placement, entitlements and capacity, management, the `VolumeProvider` seam |
| [sqlite-vfs](sqlite-vfs/) | *(partly built)* qrdb as a drop-in SQLite storage backend through a custom VFS: tier 1 (Go library on `modernc.org/sqlite`), the SDK package `sdk/go/sqlitevfs` over a remote server, the `qrdb sqlite` verbs and the restore hook are built, see [user.md](sqlite-vfs/user.md); tiers 2 and 3 of the [design](sqlite-vfs/architecture.md) are not |
| [backup-restore](backup-restore/) | shard snapshots, verification, selective restore |
| [clustering](clustering/) | peer discovery, cluster formation, membership, node admin, rebalance |
| [serving-set-placement](serving-set-placement/) | *(in progress)* a tenant's signed placement policy: which nodes may hold its Raft groups |
| [async-replica](async-replica/) | *(in progress)* an asynchronous replica of a tenant database by change shipping, with bounded lag and fenced promotion (`pkg/replica`) |
| [cluster-verification](cluster-verification/) | what "Raft clustering and storage proven" means: the gate and exit criteria, workload, ledger, history, nemesis faults, the soak and its evidence bundle, `make cluster-proof` |
| [rolling-upgrades](rolling-upgrades/) | *(in progress)* mixed-version rolling upgrades between adjacent releases: wire-version negotiation, version-gap refusal, the cross-release compatibility test plan |
| [run-modes](run-modes/) | standalone vs raft, the three capability gates, [embedding qrdb in a Go program](run-modes/user.md#embed-qrdb-in-a-go-program) |
| [capabilities](capabilities/) | the effective runtime feature profile: build tags, run mode and configuration |
| [configuration](configuration/) | load order, validation, the flag/YAML mapping |
| [deployment](deployment/) | host requirements — locked memory, container and systemd caps, the listener and firewall table — and dedicated Raft databases across nodes |
| [release](release/) | cutting a release: `make release-alpha`, VERSION as the release record, lockstep module tags, the Release workflow's post-publish validation |
| [api-server](api-server/) | the unified multi-protocol server and the `ServiceModule` seam |
| [plugin-lock](plugin-lock/) | `plugins.lock`: the plugins a distribution is built with, pinned by version and digest, and the build check that compares it with `go.mod` and `go.sum` |
| [replica-forwarding](replica-forwarding/) | a node that holds no replica of a database forwards the request to its replica leader, on the caller's behalf, on REST, gRPC, the Unix socket, QUIC, MCP and embedded; streams are refused, not forwarded |

### Security and identity

| Feature | What it covers |
|---|---|
| [barrier-seal](barrier-seal/) | the at-rest barrier, strategies, the strategy registry; sealed operation and [turning on encryption](barrier-seal/user.md); [the FIPS 140 mode tests](barrier-seal/engineering.md) |
| [shamir-custody](shamir-custody/) | Security Officers, M-of-N shares, rekey, recovery keys, root tokens |
| [ceremony](ceremony/) | the initialization ceremony state machine and share lifecycle |
| [firstboot](firstboot/) | system tenant, built-in roles, the platform admin, admin credential paths |
| [firstboot-seed](firstboot-seed/) | a signed seed applied once at first boot: tenants, their first Admins, roles, assignments and databases |
| [trust-bootstrap](trust-bootstrap/) | client-side CA trust establishment *(command shape only — see its docs)* |
| [certificate-authority](certificate-authority/) | client certificate issuance, export, revocation |
| [trust-anchors](trust-anchors/) | per-tenant registered CA certificates for bring-your-own certificate enrollment |
| [credentials](credentials/) | named credentials, versioned rotation, secret resolution |
| [key-wrapping](key-wrapping/) | the KEK provider seam (`keywrap.Provider`), the software implementation, the registry, backup's envelope encryption |
| [tenant-dek](tenant-dek/) | the per-tenant versioned data encryption keyring: encrypt, decrypt, rewrap, rotate, retire |
| [identity-rbac](identity-rbac/) | users, [roles and what each may do](identity-rbac/api.md#built-in-role-grants), the permission vocabulary, authentication, [self-registration](identity-rbac/user.md#letting-people-register-themselves), the RBAC PDP |
| [auth-factors](auth-factors/) | the `Factor` framework, the N-factor model, PIN custody |
| [audit](audit/) | compliance-grade audit logging and query |
| [rate-limit](rate-limit/) | per-permission request throttling, enforced identically across every transport; a limit per client address (`transport.client_rate_limit`) |
| [attested-caller](attested-caller/) | the attested-caller gate: admit a gated operation only from a peer whose measured state is currently acceptable |
| [multi-tenancy](multi-tenancy/) | the isolation ladder, quotas, entitlements, per-tenant barriers; a home store for every isolated tenant; strict tenant isolation *(in progress)* |

### Interfaces

| Feature | What it covers |
|---|---|
| [qrdb-console](https://github.com/automate-the-things/qrdb-console) | the Wails desktop application *(build tag `desktop`)* |
| [typescript-sdk](typescript-sdk/) | the `@qrdb/sdk` TypeScript client package, REST/Wails transports, typed errors, and contract tests |

## Feature folder coverage

These folders hold only some of the files above. The others hold all five:

| Folder | Holds |
|---|---|
| [async-replica](async-replica/) | `README.md`, `user.md`, `api.md`, `engineering.md` |
| [attested-caller](attested-caller/), [firstboot-seed](firstboot-seed/), [full-text-search](full-text-search/), [guarded-swap](guarded-swap/), [rate-limit](rate-limit/) | `user.md`, `api.md`, `architecture.md`, `engineering.md` |
| [etcd-status](etcd-status/), [etcd-watch](etcd-watch/) | `user.md`, `api.md`, `engineering.md` |
| [plugin-lock](plugin-lock/) | `README.md` |
| [rolling-upgrades](rolling-upgrades/) | `engineering.md` |
| [serving-set-placement](serving-set-placement/) | `user.md`, `api.md` |
| [sqlite-vfs](sqlite-vfs/) | `user.md`, `cli.md`, `architecture.md` |

Some documents are **companions**, not duplicates: they carry
deeper reference material that the feature files point at rather than restate.
They are listed below, each with the feature that owns it.

## Companion references

| Document | Owned by |
|---|---|
| [GLOSSARY.md](GLOSSARY.md) | everything |
| [01-architecture.md](01-architecture.md) | [key-value](key-value/), [storage-engines](storage-engines/) |
| [12-configuration.md](12-configuration.md) | [configuration](configuration/) — the full field-by-field reference |
| [api-server/modules.md](api-server/modules.md) | [api-server](api-server/) — writing and mounting a `ServiceModule` |
| [clustering/ephemeral-replica-join.md](clustering/ephemeral-replica-join.md) | [clustering](clustering/) — join attestation and rejoin from the group, for Go programs |
| [databases/README.md](databases/README.md) | [databases](databases/) |
| [sql/gorm.md](sql/gorm.md), [sql/upstream-gaps.md](sql/upstream-gaps.md) | [sql](sql/) |
| [credentials/secret-resolution.md](credentials/secret-resolution.md) | [credentials](credentials/) |
| [run-modes/benchmark.md](run-modes/benchmark.md) | [run-modes](run-modes/) — standalone measured against one-replica raft |
| [release/compatibility.md](release/compatibility.md), [release/readiness.md](release/readiness.md) | [release](release/) — the compatibility policy and the readiness audit |
| [release/extension-seams.md](release/extension-seams.md) | [release](release/), [key-wrapping](key-wrapping/), [tenant-dek](tenant-dek/) — every composition seam an upstream composer can fill, its option, and the open gaps |
| [decisions/](decisions/) — design decision records | [storage-engines](storage-engines/), [sqlite-vfs](sqlite-vfs/), [clustering](clustering/), [volume-pools](volume-pools/) |
| [SPEC.md](SPEC.md) | everything — each feature with its requirements and status |
| [plans/](plans/) — implementation plans, one per issue | the feature each plan names |
| [reference/](reference/) — unmodified copies of the standards the code implements | every feature that cites one |

## Testing

`make integration-test-<feature>` runs one feature's integration tests, without
Docker. The features it knows, and the test files each one runs, are in
[test/integration/features.mk](../test/integration/features.mk). A feature
listed there with no files runs no test. The coverage per feature and transport,
with its known gaps, is in
[test/integration/COVERAGE.md](../test/integration/COVERAGE.md);
[release/engineering.md](release/engineering.md#test-tooling-this-feature-folder-also-owns)
says where each piece of the tooling lives.

## Module

```
github.com/jeremyhahn/go-qrdb
```

## License

go-qrdb is dual-licensed: under the
[GNU Affero General Public License v3.0](../LICENSE) (AGPL-3.0), or under a
[commercial license](../LICENSE-COMMERCIAL.md). For a commercial license,
contact licensing@automatethethings.com. The notices of third-party
components are in [NOTICE](../NOTICE).
