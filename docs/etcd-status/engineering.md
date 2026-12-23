# etcd status engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Exported surface

The code is `maintenance.go`, `cluster.go` and `cluster_group.go` in `pkg/api/etcd`, under the `qrdb_etcd` build tag. The server types are not exported.

| Name | Meaning |
|---|---|
| `etcd.ServerVersion` | The version `Status` reports, `3.5.13`: the lowest etcd 3.5 release for which the Kubernetes API server's storage feature check enables `RequestWatchProgress` |
| `etcd.WithServingGroup` | The Raft group that serves the database. Without it both RPCs answer `UNAVAILABLE`. |
| `etcd.WithAdmin` | The `service.AdminServicer` that reports the group. Without it the Cluster service is not registered and `Status` answers `UNAVAILABLE`. |
| `etcd.WithMVCC` | The MVCC service that supplies the revision and the size |

## Serving group

`etcdServingGroup` in `pkg/server/server_etcd.go` picks the group when the listener starts, from where the database's store is placed:

| Placement | Group |
|---|---|
| `service.StorePlacementShard` | The database's own Raft group |
| `service.StorePlacementShared` | The system group, `shard.ShardKV` |
| `service.StorePlacementNode` | None: both RPCs answer `UNAVAILABLE` |

`AdminServicer.Status` supplies the replica ID, applied index, observer flag and members. `AdminServicer.GetShardState` supplies the term and the leader, because the term in `ShardInfo` is that of the last leadership change, not the current one.

## Database size

- `Status` reads the current revision, then answers from a cached size when that was read at the same revision or later.
- Otherwise it reads the whole database once, keys and values, in one range read of a single snapshot. The result is held in memory while it is summed.
- A listener runs one such read at a time. Concurrent callers share it.
- The read runs until it ends or the server stops. A caller that gives up does not cancel it for the others.
- On the shared store revisions are store-global, so a write to any database there makes the next `Status` read again.
- An empty store, at revision 0, has size 0 and is not read.

## Configuration

None of its own. The listener's settings are in [etcd-compatibility](../etcd-compatibility/engineering.md).

## Tests

- `test/integration/etcd_test.go` drives a running node with the upstream etcd client: every `Status` field before and after a put, the serving group's members, and the leader and term after a leadership transfer in a three-node cluster.
- `pkg/api/etcd/maintenance_test.go` and `cluster_test.go` cover the fields and refusals.
- `pkg/api/etcd/status_size_paths_test.go` and `status_size_store_test.go` cover the size: shared reads, errors, shutdown, compaction and an empty store.

Run them with `make test-etcd` and `make integration-test-etcd-compatibility`.
