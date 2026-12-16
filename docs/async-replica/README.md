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

Clients read the replica through `replica.NewReplica(store)`. Until the replica
is promoted, every client write to it is refused with `ErrReadOnlyReplica`.

## Lag

`Shipper.Status()` reports the source revision, the applied revision and the
resume revision. It also reports `RevisionLag`, `OldestUnappliedAge` (how long
the oldest change not yet applied has been waiting), `MaxLag` and
`WithinBound`. `WithinBound` is false only when `MaxLag` is set and
`OldestUnappliedAge` exceeds it.

## Promote and fencing

`Shipper.Promote(ctx, epoch)` makes the replica writable. The epoch must be
above both the source's epoch (`Config.Epoch`) and the replica's current
epoch; if it is not, the call is refused with a `FenceError` (`ErrFenced`).
Promote waits for any batch being applied to finish, persists the position,
stores the epoch durably under `EpochKey` and stops shipping. `Run` then
returns a `FenceError`, and a shipper opened later on the same store applies
nothing.

The old source is fenced by raising its `Fence` (`replica.OpenFence`) to the
new epoch. After that, a writer that still holds the older epoch
(`Fence.Writer(store, epoch)`) has every `Put` and `Delete` refused with a
`FenceError`.
