# Async replica

SPEC row `async-replica` (#2234). Package `pkg/replica` keeps an asynchronous
replica of a tenant database by continuous change shipping, reports its lag
against a configured bound, and promotes it under a fencing epoch.

## Shipping

A `Shipper` reads the source store's revision-ordered change stream
(`replica.HubSource`: a `pkg/watch.Hub` prefix watch opened at a start
revision, which replays history and then hands off to live delivery).
`replica.NewShipper(ctx, cfg)` validates the config and loads the persisted
position, and returns `(*Shipper, error)`; handle the error before calling
`Run`:

```go
sh, err := replica.NewShipper(ctx, replica.Config{
	Source:       replica.HubSource{Hub: hub, History: history, Prefix: "/db/"},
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

### Shipping from another cluster

`HubSource` needs the source's in-process hub and its attached history
replayer, so it only ships a database served by the same process. To ship a
database from another cluster, use `replica.EtcdSource`, built with the
`qrdb_etcd` build tag. It reads the keys under `Prefix` from the source
database's etcd listener with an etcd client watch, and samples the source
revision for lag (it is a `RevisionRefresher`).

The caller dials and owns `Client`: an authenticated `clientv3.Client` with TLS
and the client certificate the source's etcd listener asks for. `EtcdSource`
never dials, reads a credential or closes the client. Use it by pointer:

```go
// Built with -tags qrdb_etcd.
sh, err := replica.NewShipper(ctx, replica.Config{
	Source:       &replica.EtcdSource{Client: cli, Prefix: "/db/"},
	Store:        replicaStore,
	SourcePrefix: "/db/",
	TargetPrefix: "/db/",
	MaxLag:       5 * time.Second,
})
```

`TestReplicaShipsFromAnotherClusterOverEtcd`
(`test/integration/replica_etcd_source_test.go`, tags `integration` and
`qrdb_etcd`) ships this way from a node's etcd listener.

### Applying changes

The shipper applies each change to the replica store, mapping
`SourcePrefix` to `TargetPrefix`, and persists a resume position under
`PositionKey`.

- A restart resumes at the first revision that may be incomplete. Re-applying
  it is idempotent, so no change is lost or applied twice in effect.
- A source compacted past the stored position stops the shipper with
  `ErrResyncRequired`.
- A stream that ends with a retryable error is reopened after `RetryInterval`.
- A shipped key that lands on one of the replica's own state keys
  (`PositionKey`, `EpochKey`, or anything under `StateKeyPrefix`) is skipped
  and counted in `Status.RefusedKeys`.

Clients use the replica through `shipper.Replica()`, the view that shares the
shipper's fence: until the replica is promoted, every client write to it is
refused with `ErrReadOnlyReplica`, and after `Promote` (or after a restart on a
promoted store) it accepts writes. Do not hand clients
`replica.NewReplica(store)` for a replica you will promote: that view has no
fence, so it refuses writes with `ErrReadOnlyReplica` even after a successful
promotion.

## Lag

`Shipper.Status()` reports the source revision, the applied revision and the
resume revision. It also reports `RevisionLag`, `OldestUnappliedAge` (how long
the oldest change not yet applied has been waiting), `MaxLag` and
`WithinBound`. The age of a pending change is measured from when the shipper
first observed its revision (on the stream, a progress watermark or a revision
sample), not from when the source committed it.

`WithinBound` is true unless `MaxLag` is set and one of two rules breaks it:

- `OldestUnappliedAge` exceeds `MaxLag`; or
- the source is a `RevisionRefresher` (a remote source such as `EtcdSource`)
  and its revision has not been sampled successfully within `MaxLag`. The
  shipper then cannot see how far the source has moved, so a stale sample
  reports `WithinBound` false even while `RevisionLag` and
  `OldestUnappliedAge` are both zero.

While sampling fails, `LastError` holds the sample's error (`qrdb/replica:
sample source revision: ...`); otherwise it holds the last stream or apply
error. During a source outage, read `WithinBound` false with a sample error in
`LastError` as "lag unknown": the replica may be behind by an unmeasured
amount, not caught up.

## Promote and fencing

`Shipper.Promote(ctx, epoch)` makes the replica writable. The epoch must be
above both the source's epoch (`Config.Epoch`) and the replica's current
epoch; if it is not, the call is refused with a `FenceError` (`ErrFenced`).
Promote waits for any batch being applied to finish, persists the applied
revision as the position, stores the epoch durably under `EpochKey` and stops
shipping. `Run` then returns a `FenceError`, and a shipper opened later on the
same store applies nothing.

### What a promote keeps

A shipper batch is one source watch response, with any `Fragment` responses
before it joined to it. Each batch is applied whole, under the fence, and a
promote lands between batches, never inside one. A batch is not always a whole
source transaction:

- A revision replayed from history arrives as one batch, so it is kept whole
  or not at all.
- `HubSource` delivers a live revision one event per response. A multi-key
  transaction committed while the shipper streams therefore spans several
  batches, and a promote can fall between them: the replica keeps part of the
  transaction, and `Promotion.AppliedRevision` (the persisted position) still
  names its revision.
- `EtcdSource` joins a response the listener fragments, but a source that sends
  one revision as several whole responses splits it the same way.

`Promote` does not wait for changes still queued at the source or in the
stream, and does not check `MaxLag` or `WithinBound`: it keeps exactly what
was applied when it ran.

### Planned cutover

To promote with nothing lost and no transaction split:

1. Quiesce the source: stop every source write, by raising the fence its
   writers share or by disabling writes outright (see "Fencing the old
   source").
2. Read the source's final revision `R` (for `EtcdSource`, the header revision
   of a read on the source; for `HubSource`, `History.CurrentRevision()`).
3. Wait until `Shipper.Status().ResumeRevision` is at least `R`.
   `AppliedRevision` is not enough: it reaches `R` as soon as the first batch
   at `R` is applied, while the persisted position stays at `R-1` until the
   source's progress watermark (sent while the source is idle) shows `R`
   delivered whole. A `pkg/watch.Hub` offers one every
   `watch.DefaultProgressInterval` (10s) unless built with
   `watch.WithProgressInterval`.
4. Call `Promote` with an epoch above the source's.

An unplanned failover, with the source unreachable, promotes what has been
applied: the replica may lack the source's last changes and may hold part of
its last transaction.

### Fencing the old source

`Promote` makes the target writable at once; it does nothing to the source.
Fence the old source before any client writes to the target, or both sides
can accept writes after the cutover.

A source writer is fenced only through the `Fence` instance it was built from
(`fence.Writer(store, epoch)`): its `Put` and `Delete` check that instance's
epoch in memory and are refused with a `FenceError` once the epoch is above
theirs. So:

- Raise the fence the active source writers share: `fence.Raise(ctx, epoch)`
  on the same `*Fence` their `FencedStore`s came from, to the promotion's
  epoch. A `Fence` newly opened with `replica.OpenFence` on the same store and
  key does store the new epoch durably, but writers attached to another
  instance keep the epoch they loaded and keep writing until they reopen it.
- Writers that do not go through a `Fence` are not fenced by it. The source's
  etcd listener, which an `EtcdSource` ships from, has no `Fence.Writer`
  integration: etcd clients writing to it are never refused by an epoch.
  Disable those writes independently (stop the listener or the writing
  clients, or revoke their access) before allowing target writes.

Only when every source write path is fenced or disabled does a write at the
older epoch get refused, as `docs/SPEC.md` row `async-replica` requires.
