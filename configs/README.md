<!--
Copyright 2026 Jeremy Hahn
Licensed under the Apache License, Version 2.0
-->

# Example Configurations

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> Index of the example configurations; `docs/12-configuration.md` is the key reference.

One exemplar per supported cell of the run-mode × state-machine matrix.
Terminology is defined in [docs/GLOSSARY.md](../docs/GLOSSARY.md) — read it
first; "storage backend", "state machine type", and "run mode" are three
different knobs.

## The matrix

Run modes (see the glossary): **standalone = no Raft**, the whole data plane
(KV, batch, transactions, MVCC, watch, lease, lock) plus the security core;
**raft** (single or clustered) adds etcd, cluster membership, rebalance and
shard backup/restore. An absent `mode` means raft.

| Run mode | Replication | Status | Exemplar |
|---|---|---|---|
| Embedded, `embedded://` (SQL driver DSN) | none — raft-free | implemented (KV, entity and collection tables; no `CREATE TABLE`, no daemon services) | DSNs below (not YAML) |
| Embedded, `node://` / `sdk/go/node.NewStandaloneNode` | none — raft-free (`backend.LocalBackend`) | implemented (full in-process service stack) | programmatic (`qrdbconfig.Config`) |
| Embedded, `sdk/go/node.NewClusteredNode` | multi-replica Raft, in-process | implemented | programmatic |
| **Standalone daemon** (`mode: standalone`) | **none — raft-free** | implemented: `qrdbd` composes the same LocalBackend stack the SDK uses; it has no cluster, backup, rebalance or etcd services | [`qrdb-standalone-pebble.yaml`](qrdb-standalone-pebble.yaml) / [`memory`](qrdb-standalone-memory.yaml) / [`file`](qrdb-standalone-file.yaml) |
| Raft single-node daemon | single-replica Raft (quorum of 1) | implemented (the default when `mode` is absent) | [`qrdb.yaml`](qrdb.yaml) (pebble SM), [`qrdb-raft-single-mvcc.yaml`](qrdb-raft-single-mvcc.yaml) (mvcc SM), [`qrdb-dev.yaml`](qrdb-dev.yaml) (memory SM, dev) |
| Raft clustered daemon (3 nodes) | multi-replica Raft | implemented | [`qrdb-cluster-node1.yaml`](qrdb-cluster-node1.yaml) / [`node2`](qrdb-cluster-node2.yaml) / [`node3`](qrdb-cluster-node3.yaml) |
| Raft SM over file/memory storage (`raft.sm_storage`, with `sm_type: disk`/`fast`) | Raft | implemented: file backend with durable atomic writes + all-or-nothing commit journal; objstore remains a snapshot/backup tier and is refused as the hot apply path | flags: `--sm disk --sm-storage file` |

**Every `sm_type` but `regular` starts a raft daemon** — `pebble` (the
default), `mvcc`, `memory`, `standard`, `concurrent`, `fast`, `disk` and
`highperf`. Each serves KV, batches, the guarded verbs and transactions; only `mvcc`
keeps revisions. See
[../docs/run-modes/architecture.md](../docs/run-modes/architecture.md#raft--single--or-multi-node).

Standalone composes the MVCC engine over every backend (memory, file, pebble,
objstore; `NewLocalEngine` in `pkg/server/lifecycle/local.go`), so each serves
the same data plane.

## Embedded DSN examples (`database/sql` driver)

```go
// Raft-free, in-process, volatile:
db, _ := sql.Open("qrdb", "embedded://memory?database=mydb")

// Raft-free, in-process, durable pebble:
db, _ := sql.Open("qrdb", "embedded:///var/lib/myapp/qrdb?backend=pebble&database=mydb")

// Full in-process standalone node (needs a blank import of sdk/go/driver/node;
// full service stack incl. SQL catalog, no protocol server binds a port):
db, _ := sql.Open("qrdb", "node:///var/lib/myapp/qrdb?backend=pebble&database=mydb")
```

Without `backend`, both schemes use the memory backend, even when the DSN names
a data directory.

## Choosing `sm_type`

This applies to `mode: raft` only; standalone always keeps revisions.

- `pebble` — the default, durable. Serves transactions, watch, lease and lock,
  but keeps no revisions.
- `mvcc` — durable, and the only type that keeps revisions. Required for
  `kv get --at-revision`, revision compares in a transaction, and `kv restore`.
- `disk`, `fast` — store through the backend `raft.sm_storage` selects.
- `memory`, `standard`, `concurrent`, `highperf` — hold their data in memory;
  use them for development and tests.
- `regular` — `qrdbd` refuses to start on it, because it serves no leases.

## Cluster notes

- Each node's YAML differs only in `replica_id`, its own addresses, and
  (optionally) per-node paths; `peers` lists the SAME full founding member
  set on every node, and every founding node uses `join: false`.
- A node added AFTER formation uses `join: true` and is snapshot-fed;
  never restart an existing member with `join: true`.
- Production clusters use mTLS with SPIFFE SANs
  (`spiffe://{trust_domain}/node/{raftAddr}`); see
  [docs/deployment-multi-node-raft.md](../docs/deployment-multi-node-raft.md).
