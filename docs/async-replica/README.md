# Async replica

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> This is a Go library only: no server offers it.

[SPEC](../SPEC.md) row `async-replica`. Package `pkg/replica` keeps an
asynchronous replica of a database by continuous change shipping, reports its
lag against a configured bound, and promotes it under a fencing epoch.

A Go program that imports `pkg/replica` runs the shipper itself. `qrdbd`,
`qrdb` and the SDK do not use the package: there is no server setting, CLI
verb, endpoint, RPC or tool for an async replica, and so no `cli.md` here.

- [user.md](user.md): set up a replica, watch its lag, promote it and fence the
  old primary.
- [api.md](api.md): the exported Go surface, defaults and errors.
- [engineering.md](engineering.md): why the shipper is built this way.

## Shipping

A `Shipper` reads a `Source`, the source database's keys under one prefix in
ascending revision order, and applies each change to the replica store. The
stream replays history from a start revision, then continues live.

### From another cluster

`replica.EtcdSource` (build tag `qrdb_etcd`) reads the keys under `Prefix` from
the source database's etcd listener:

```go
// Built with -tags qrdb_etcd.
sh, err := replica.NewShipper(ctx, replica.Config{
	Source:       &replica.EtcdSource{Client: cli, Prefix: "/db/"},
	Store:        replicaStore,
	SourcePrefix: "/db/",
	TargetPrefix: "/db/",
	MaxLag:       5 * time.Second,
})
if err != nil {
	return err
}
runErr := make(chan error, 1) // receive from it to learn why shipping stopped
go func() { runErr <- sh.Run(ctx) }()
```

The caller dials and owns `Client`: an authenticated `clientv3.Client` with TLS
and the client certificate the source's etcd listener asks for. `EtcdSource`
never dials, reads a credential or closes the client. Use it by pointer.

`TestReplicaShipsFromAnotherClusterOverEtcd`
(`test/integration/replica_etcd_source_test.go`, tags `integration` and
`qrdb_etcd`) ships this way from a node's etcd listener.

### From the same process

`replica.HubSource{Hub: hub, History: history, Prefix: "/db/"}` reads a
`watch.Hub` in the same process. The hub must have history attached
(`Hub.SetHistory` or `Hub.AttachHistory`); `History` reports the source's
current revision. The caller supplies the `watch.HistoryReplayer`: the MVCC
engine attaches its own to its hub, but does not export it.

### Applying changes

The shipper maps `SourcePrefix` to `TargetPrefix` and persists a resume
position under `PositionKey` in the replica store.

- A restart resumes at the first revision that may be incomplete. Re-applying
  it is idempotent, so no change is lost or applied twice in effect.
- A stream that ends is reopened from the position after `RetryInterval`,
  unless the context ended, the replica was promoted or the source reported a
  compaction.
- A shipped key that lands on one of the replica's own state keys
  (`PositionKey`, `EpochKey`, or anything under `StateKeyPrefix`) is skipped
  and counted in `Status.RefusedKeys`.

### Client access

Give clients `shipper.Replica()`. Until the replica is promoted, its `Put` and
`Delete` return `ErrReadOnlyReplica`; after `Promote`, or after a restart on a
promoted store, they write.

Do not give clients `replica.NewReplica(store)` for a replica you will promote:
that view has no fence and refuses writes even after a promotion.

A source compacted past the position stops `Run` with `ErrResyncRequired`, and
the package does not seed a replica:
[Compaction and seeding](user.md#compaction-and-seeding).

## Lag

`Shipper.Status()` reports the source, applied and resume revisions,
`RevisionLag`, `OldestUnappliedAge`, `MaxLag` and `WithinBound`. The age of a
pending change is measured from when the shipper first observed its revision,
not from when the source committed it.

`WithinBound` is true unless `MaxLag` is set and one of two rules breaks it:

- `OldestUnappliedAge` exceeds `MaxLag`; or
- the source is a `RevisionRefresher` (a remote source such as `EtcdSource`)
  and its revision has not been sampled successfully within `MaxLag`. A stale
  sample reports `WithinBound` false even while `RevisionLag` and
  `OldestUnappliedAge` are both zero.

While sampling fails, `LastError` holds the sample's error
(`qrdb/replica: sample source revision: ...`). Otherwise it holds the last
stream or apply error, which stays after shipping recovers: use `Streaming` to
see whether a stream is open. `WithinBound` false with a sample error means
"lag unknown": the replica may be behind by an unmeasured amount.

## Promote and fencing

`Shipper.Promote(ctx, epoch)` makes the replica writable. The epoch must be
above both the source's epoch (`Config.Epoch`) and the replica's current
epoch; otherwise the call returns a `FenceError` (`ErrFenced`). Promote waits
for the batch being applied, persists the applied revision as the position,
stores the epoch under `EpochKey` and stops shipping. `Run` then returns a
`FenceError`, and a shipper opened later on the same store applies nothing.

### What a promote keeps

A batch is one source watch response, with any `Fragment` responses before it
joined to it. Each batch is applied under the fence, and a promote lands
between batches, never inside one.

- A revision replayed from history is one batch, kept whole or not at all.
- `EtcdSource` on a go-qrdb listener also receives each live revision as one
  batch. A source that sends one revision as several whole responses splits it.
- `HubSource` receives a live revision one event per response. A promote can
  fall inside a live multi-key transaction: the replica keeps part of it, and
  `Promotion.AppliedRevision` still names its revision.

`Promote` does not wait for changes still queued at the source or in the
stream, and does not check `MaxLag` or `WithinBound`: it keeps exactly what
was applied when it ran.

To promote with nothing lost, follow the
[planned cutover](user.md#planned-cutover). `Promote` does nothing to the
source: [fence the old primary](user.md#4-fence-the-old-primary) before any
client writes to the replica.
