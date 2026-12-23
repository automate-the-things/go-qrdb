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

`--mode raft`, `--replica-id 1`, `--raft-address 127.0.0.1:63001` and
`--peers 1=127.0.0.1:63001` are the defaults, so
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

Then confirm the mode with `qrdb admin capabilities --output json`.

## Common tasks

**Run embedded, in your own process.** Embedded is a deployment shape of
standalone, not a third mode, and it serves watch, leases and locks:

```go
n, err := node.NewStandaloneNode(ctx, cfg, nil)
if err != nil {
	return err
}
defer n.Close()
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
mode.

## What survives a restart

Leases do. A lease held when the server stops is still there when it starts
again, with its keys, and gets **one full TTL** from the restart to be renewed.
A holder that is still running renews as usual; a holder that died with the
process loses its keys — and its locks — one TTL after the restart. This is the
same in both modes. Watches do not survive: a consumer reconnects and resumes
from the last revision it saw.

## Troubleshooting

**"requires mode: raft" or "cluster operation not supported".** The feature
needs a cluster: the etcd listener, membership, replica states or a snapshot.
Rebalance and shard backup need one too; a standalone daemon does not serve
them. Move to raft mode — a single-node raft server is enough — or do without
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
