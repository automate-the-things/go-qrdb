# Async replica

> **Status: IN PROGRESS: Go library only, no server offers it.** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

[SPEC](../SPEC.md) row `async-replica` (#2234). Package `pkg/replica` keeps an
asynchronous replica of a database by continuous change shipping, reports its
lag against a configured bound, and promotes it under a fencing epoch.

A Go program that imports `pkg/replica` runs the shipper itself. `qrdbd`,
`qrdb` and the SDK do not use the package: there is no server setting, CLI
verb, endpoint, RPC or tool for an async replica, and so no `cli.md` or
`api.md` here. [engineering.md](engineering.md) lists the exported surface,
defaults and errors.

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

### Compaction and seeding

A source compacted past the position stops `Run` with `ErrResyncRequired`: the
missing changes are gone from the stream. The package does not seed a replica.
A store with no position starts at revision 1, so a source whose keys under
the prefix have ever been compacted cannot be shipped to an empty store.

A snapshot recovery on the source also cancels an `EtcdSource` stream. When
the source's keys have been compacted, the listener reports it as a compaction
at their floor, so `Run` returns `ErrResyncRequired` even if the position is
above that floor. `Run` can then be called again and resumes; if it returns
`ErrResyncRequired` again, the position is at or below the floor.

### Client access

Give clients `shipper.Replica()`. Until the replica is promoted, its `Put` and
`Delete` return `ErrReadOnlyReplica`; after `Promote`, or after a restart on a
promoted store, they write.

Do not give clients `replica.NewReplica(store)` for a replica you will promote:
that view has no fence and refuses writes even after a promotion.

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

### Planned cutover

To promote with nothing lost and no transaction split:

1. Stop every source write (see "Fencing the old source").
2. Read the source's final revision `R`: for `EtcdSource`, the header revision
   of a read on the source; for `HubSource`, `History.CurrentRevision()`.
3. Cancel the context given to `Run`, wait for `Run` to return, and call `Run`
   again with a new context. The new stream replays from the position and ends
   its replay with a progress watermark at the source's current revision.
4. Wait until `Status().ResumeRevision` is at least `R`. `AppliedRevision` is
   not enough: it reaches `R` with the first batch at `R`, while the position
   stays at `R-1` until a watermark shows `R` delivered whole. If the source
   node had not yet applied `R` when the stream opened, repeat step 3.
5. Call `Promote` with an epoch above the source's.

Without the restart in step 3 the position can stay at `R-1`. An idle MVCC
database's hub sends no live watermark, because `Hub.Publish`, which the MVCC
engine uses, does not advance the revision `watch.DefaultProgressInterval`
watermarks are taken from. An etcd listener sends one every 10 minutes.

An unplanned failover, with the source unreachable, promotes what has been
applied: the replica may lack the source's last changes and, where a revision
can be split, may hold part of its last transaction.

### Fencing the old source

`Promote` does nothing to the source. Fence the old source before any client
writes to the target, or both sides can accept writes after the cutover.

- **Writers built from a `Fence`** (`fence.Writer(store, epoch)`): call
  `fence.Raise(ctx, epoch)` with the promotion's epoch on the same `*Fence`.
  Their `Put` and `Delete` then return a `FenceError`. The check is in memory,
  per instance: a `Fence` newly opened with `replica.OpenFence` on the same
  store and key stores the new epoch, but writers of another instance keep
  writing until they reopen it.
- **All other writers** are not fenced by an epoch. No go-qrdb server path uses
  `Fence`, so writes through the source's etcd listener or any other listener
  are never refused by one. Stop the listener or the writing clients, or revoke
  their access, before allowing target writes.
