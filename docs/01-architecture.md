# QRDB Architecture Overview

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-24
> Companion reference; the feature folders under `docs/` are the contract and win on any disagreement.

<!--
Copyright 2026 Jeremy Hahn

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

## Overview

QRDB (QuicRaft DB) is a distributed transactional key-value store in the
same class as etcd. It provides MVCC versioning, compare-and-swap
transactions, distributed leases, watch notifications and linearizable
reads. In cluster mode its writes are replicated through multi-group Raft
consensus over QUIC.

This page shows how the parts fit together. The design of each feature is in
its own folder; [Where each design is described](#where-each-design-is-described)
lists them all. [SPEC.md](SPEC.md) holds the requirements and the status of
each feature.

## Running a node

Start a single-node Raft daemon from the repository root:

```bash
make build
./bin/qrdbd start --config configs/qrdb.yaml
```

A new node's barrier is uninitialized; run first boot as in
[firstboot/user.md](firstboot/user.md#walkthrough-one-node-from-your-own-certificates),
with `--ca-file data/ca.pem` for the certificates this start generates.
`configs/qrdb.yaml` requires a client certificate, so afterwards query the node
with an administrator's certificate and key, and the node's CA:

```bash
./bin/qrdbd status --tls-ca-file data/ca.pem \
  --tls-cert-file <admin-cert.pem> --tls-key-file <admin-key.pem>
```

The default ports are these (QUIC and MCP are off unless enabled with
`--enable-quic` and `--enable-mcp`):

| Flag | Default | Serves |
|---|---|---|
| `--listen` | `0.0.0.0:63001` | Raft bind address (peer traffic, not REST) |
| `--admin-port` | `63002` | REST and admin HTTP |
| `--grpc-port` | `63003` | gRPC |
| `--quic-port` | `63004` | QUIC |
| `--mcp-port` | `63005` | MCP |
| `--bootstrap-noise-port` | `63006` | Noise bootstrap |

See [the flag-to-field mapping](12-configuration.md#cli-flag-to-yaml-field-mapping),
or `qrdbd start --help`, for the flags.

## The stack

```mermaid
flowchart TB
    app["A Go program that embeds QRDB"]
    clients["Clients<br/>Go SDK, TypeScript SDK, etcd v3, MySQL / PostgreSQL wire"]
    qr["go-qrdb<br/>qrdbd, sdk/go/node, ServiceModule"]
    raft["go-quicraft<br/>Raft over QUIC, WAL, sessions"]
    enc["go-enclave<br/>locked memory"]

    app -->|"NewStandaloneNode / NewClusteredNode"| qr
    clients -->|"Unix socket, gRPC, QUIC, REST, MCP"| qr
    qr --> raft
    qr --> enc
    raft --> enc
```

| Mode | How |
|---|---|
| Embedded | `sdk/go/node` (`NewStandaloneNode`, `NewClusteredNode`) starts the server in the caller's process. `Node.Client()` talks to it over `sdk/go/transport/embedded`. The program can mount its own services with `WithModule` and an `apimodule.ServiceModule`. See [run-modes/user.md](run-modes/user.md#embed-qrdb-in-a-go-program). |
| Remote | `qrdbd` runs standalone or as a cluster member. `sdk.NewClient` reaches it over `sdk/go/transport/{unix,grpc,quic,rest,mcp}`. |
| Cluster | Data is divided across Raft groups run by go-quicraft; peers talk over QUIC with mutual TLS. See [clustering/architecture.md](clustering/architecture.md). |

`cmd/qrdbd` and `sdk/go/node` are siblings. The daemon is not built on the
embedded node: each assembles the server itself with `server.New`, and each
wires the per-tenant infrastructure (host registry, Raft backend factory,
placement reconciler) through `server.BuildTenantInfra`.

## Layers

```
Transports        REST, gRPC, gRPC-Web, QUIC, Unix socket, MCP, etcd   pkg/api/*
     |
Service layer     one service type per feature domain                  pkg/service
     |
Backend           service.Host: SyncPropose / SyncRead
     |
     +-- cluster:    go-quicraft -> state machine      pkg/store, pkg/statemachine
     +-- standalone: LocalBackend (no Raft)            pkg/backend
     |
Store engine      MVCCEngine, KVEngine                                 pkg/engine
     |
Storage backend   memory, file, pebble, objstore                       pkg/storage
```

- **Transports** translate requests and errors. They call the service layer and
  never propose to Raft themselves. See
  [api-server/architecture.md](api-server/architecture.md).
- **The service layer** encodes a command and hands it to `service.Host`, so the
  same service code runs with and without Raft.
- **State machines** apply committed commands in clustered mode. The boundary
  with go-quicraft is its `sm` interfaces.
- **Store engines** hold the command handlers. `MVCCEngine` serves the full
  feature set; `KVEngine` serves plain get, put, delete, list and scan. The
  daemon and the embedded node build the MVCC engine for local storage
  (`lifecycle.NewLocalEngine`). The `qrdb` desktop binary's local server can
  select `kv`, and the SDK's `NewEmbeddedKVStore` always uses `KVEngine`.
- **Storage backends** implement `storage.Storage`. See
  [storage-engines/architecture.md](storage-engines/architecture.md).

### Which state machine runs

`raft.sm_type` selects it: `pebble` (the default), `mvcc`, `memory`,
`standard`, `concurrent`, `fast`, `disk`, `highperf` or `regular`.

- In the daemon, `pebble` runs `PebbleStateMachine`. It applies commands to
  PebbleDB itself, with no store engine and no revision history.
- `mvcc` runs `MVCCStateMachine`, which applies commands through an
  `MVCCEngine` over PebbleDB.
- A clustered embedded node runs the MVCC store when `sm_type` is unset,
  `pebble` or `mvcc`.

`raft.sm_storage` picks the storage backend, and applies only to `disk` and
`fast`. The state machines differ in when a write is durable; see
[key-value/engineering.md](key-value/engineering.md).

## Data flow

The cluster paths below show `raft.sm_type: mvcc`.

### Write

```
Client          PUT /kv/mykey, or gRPC Put
  v
Transport       find the handler, read key and value
  v
KVService.Put   kv.EncodePut(key, value), host.SyncPropose(ctx, shardID, cmd)
  v
go-quicraft     propose, replicate, commit to the WAL, apply
  v
MVCCStateMachine.Update
                1. the engine stages every entry of the apply in one batch
                2. the revision counter and last applied index join that batch
                3. the batch commits
                4. the new read view is published
                5. watch events are delivered
  v
Client          204 No Content, or gRPC OK
```

The data and the last applied index commit in one batch, so a restart never
finds one without the other. Watch events are delivered after the commit and
after the new view is visible, so a client that reads on an event sees the
change it was told about.

In standalone mode `LocalBackend` passes the command straight to the engine.

### Linearizable read

```
Client          GET /kv/mykey, or gRPC Get
  v
KVService.Get   host.SyncRead(ctx, shardID, key)
  v
go-quicraft     ReadIndex: a quorum confirms the leader, then the read waits
                until this replica has applied up to that index
  v
MVCCStateMachine.Lookup
                reads the last published view
  v
Client          200 OK and the value, or a gRPC GetResponse
```

The weaker consistency levels are described in
[key-value/user.md](key-value/user.md#choosing-a-consistency-level).

### Transaction

`TransactionService` encodes the comparisons, the success operations and the
failure operations into one command. The state machine evaluates every
comparison against its current state during apply. If all pass it applies the
success operations; otherwise it applies the failure operations. Either set is
applied atomically. See
[transactions/architecture.md](transactions/architecture.md).

## Rules that span packages

- **Every state machine handles every base KV op code.** A state machine that
  omits one still compiles and starts, and fails only when such an entry is
  applied. Add an op code everywhere in the same change. The conformance tests
  `pkg/statemachine/putifabsent_test.go` and `guarded_ops_test.go` enforce it.
- **The extended wire protocol belongs to go-qrdb.** The base KV op codes (1-4)
  live in go-quicraft's `pkg/sm/kv`; everything above them is defined in
  `pkg/protocol`. Encoders refuse a field that its length prefix cannot
  describe.
- **Errors are typed structs**, kept in the package that returns them, so
  callers use `errors.As`.

The details, including guarded writes and wire-field limits, are in
[key-value/engineering.md](key-value/engineering.md).

## Capabilities

Time series, vectors, SQL, the MySQL and PostgreSQL wire protocols, etcd and
full-text search are optional, and each is compiled in by its own build tag.
What a node serves is then narrowed by its run mode and configuration. Clients
read the result from `GET /capabilities` or the `qrdb_capabilities` MCP tool.
See [capabilities/architecture.md](capabilities/architecture.md).

## Desktop and web interface

The front end is developed in a separate repository,
[qrdb-console](https://github.com/automate-the-things/qrdb-console). This
repository holds two attachment points for it:

- `make build-server-webui` embeds a bundle staged in `cmd/qrdbd/webui_dist/`
  into `qrdbd`. The default `make build` is headless.
- `cmd/qrdb` holds the Go side of the desktop application, compiled only with
  the `desktop` build tag. Without it, `qrdb` is the command-line client.

## Where each design is described

| Area | Pages |
|---|---|
| Data model | [key-value](key-value/architecture.md), [transactions](transactions/architecture.md), [leases](leases/architecture.md), [watch](watch/architecture.md), [collections](collections/architecture.md), [secondary-indexes](secondary-indexes/architecture.md), [guarded-swap](guarded-swap/architecture.md), [row-locking](row-locking/architecture.md), [distributed-locks](distributed-locks/architecture.md), [coordination](coordination/architecture.md) |
| Query and search | [sql](sql/architecture.md), [sqlite-vfs](sqlite-vfs/architecture.md), [full-text-search](full-text-search/architecture.md), [vectors](vectors/architecture.md), [embeddings](embeddings/architecture.md), [rag](rag/architecture.md), [time-series](time-series/architecture.md) |
| Storage | [storage-engines](storage-engines/architecture.md), [volume-pools](volume-pools/architecture.md), [backup-restore](backup-restore/architecture.md) |
| Cluster | [clustering](clustering/architecture.md), [replica-forwarding](replica-forwarding/architecture.md), [cluster-verification](cluster-verification/architecture.md), [rate-limit](rate-limit/architecture.md) |
| Databases and tenants | [databases](databases/architecture.md), [multi-tenancy](multi-tenancy/architecture.md), [tenant-dek](tenant-dek/architecture.md) |
| Identity and access | [identity-rbac](identity-rbac/architecture.md), [auth-factors](auth-factors/architecture.md), [attested-caller](attested-caller/architecture.md), [credentials](credentials/architecture.md), [audit](audit/architecture.md) |
| Keys and trust | [barrier-seal](barrier-seal/architecture.md), [key-wrapping](key-wrapping/architecture.md), [shamir-custody](shamir-custody/architecture.md), [ceremony](ceremony/architecture.md), [certificate-authority](certificate-authority/architecture.md), [trust-anchors](trust-anchors/architecture.md), [trust-bootstrap](trust-bootstrap/architecture.md) |
| Interfaces | [api-server](api-server/architecture.md), [etcd-compatibility](etcd-compatibility/architecture.md), [typescript-sdk](typescript-sdk/architecture.md) |
| Running a node | [run-modes](run-modes/architecture.md), [configuration](configuration/architecture.md), [capabilities](capabilities/architecture.md), [firstboot](firstboot/architecture.md), [firstboot-seed](firstboot-seed/architecture.md), [deployment](deployment/architecture.md), [release](release/architecture.md) |

[README.md](README.md) indexes every folder, including those with no
architecture page, and [12-configuration.md](12-configuration.md) is the full
YAML reference.
