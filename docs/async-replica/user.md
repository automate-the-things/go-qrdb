# Async Replica — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> This is a Go library only: no server offers it.

This guide shows a Go program how to set up a replica, watch its lag, promote
it and fence the old primary. All of it uses the Go package `pkg/replica`.
`qrdbd`, `qrdb` and the SDK have no command, setting, endpoint, RPC or tool
for an async replica.

[README.md](README.md) explains how shipping works. [api.md](api.md) lists
every type, default and error.

## Before you start

You need:

- **A source.** Either the etcd listener of another cluster, or a
  `watch.Hub` with history attached in the same process.
- **A replica store**: a `kvstore.KVStore` that only the shipper writes.
- **An etcd client**, for a source in another cluster: a `clientv3.Client`
  that you dial, with TLS and the client certificate the listener asks for.
  Build your program with `-tags qrdb_etcd`.
- **The full history of the source prefix**, for an empty replica store. See
  [Compaction and seeding](#compaction-and-seeding).

Only keys and values are shipped. The replica does not keep a key's lease,
version, create revision or modification revision.

## 1. Set up a replica

Create one shipper per replica store and run it:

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
runCtx, stop := context.WithCancel(ctx)
defer stop()
runErr := make(chan error, 1)
go func() { runErr <- sh.Run(runCtx) }()

clientStore := sh.Replica() // read-only until the replica is promoted
```

- Set the source's `Prefix` and `SourcePrefix` to the same value. A key outside
  `SourcePrefix` is not shipped.
- Set `MaxLag`. With 0, no bound is checked.
- Give clients `sh.Replica()`, never `replicaStore` or
  `replica.NewReplica(replicaStore)`. The first would let them write to the
  replica; the second still refuses writes after a promotion.
- If the source already runs under a fencing epoch, set `Epoch` to it.

To restart, create a shipper with the same store, prefixes and state keys. It
resumes from the position saved in the store.

### Compaction and seeding

A source compacted past the position stops `Run` with `ErrResyncRequired`: the
missing changes are gone from the stream. The package does not seed a replica.
A store with no position starts at revision 1, so a source whose keys under
the prefix have ever been compacted cannot be shipped to an empty store.

A snapshot recovery on the source also cancels an `EtcdSource` stream. When
the source's keys have been compacted, the listener reports it as a compaction
at their floor, so `Run` returns `ErrResyncRequired` even if the position is
at or above that floor. `Run` can then be called again and resumes; if it
returns `ErrResyncRequired` again, the position is below the floor.

## 2. Watch its lag

Read `Status()` at any time; it does not stop the shipper.

```go
st := sh.Status()
if !st.WithinBound || !st.Streaming {
	log.Printf("replica: revisions=%d age=%s streaming=%t err=%v",
		st.RevisionLag, st.OldestUnappliedAge, st.Streaming, st.LastError)
}
```

| What you see | What it means |
|---|---|
| `WithinBound` true, `Streaming` true | the replica is inside `MaxLag` |
| `WithinBound` false, `LastError` starts with `qrdb/replica: sample source revision:` | lag unknown: the source revision could not be read within `MaxLag` |
| `WithinBound` false, `OldestUnappliedAge` above `MaxLag` | the replica is behind, or see the note below |
| `Streaming` false | no stream is open; the shipper retries after `RetryInterval` unless `Run` has returned |
| `RefusedKeys` above 0 | a shipped key landed on a replica state key and was skipped; `LastRefusedKey` names it |

`LastError` keeps the last stream or apply error after shipping recovers. Use
`Streaming`, not `LastError`, to see whether a stream is open.

**Writes outside the prefix count as lag.** The source revision covers the
source's whole store, but the applied revision moves only with a change under
the prefix or a progress watermark. If other keys are written while the prefix
is idle, `RevisionLag` and `OldestUnappliedAge` grow, and `WithinBound` can turn
false, although nothing under the prefix is missing. The next change under the
prefix, or the next watermark, clears it.

Watch `runErr` too. When `Run` returns, shipping has stopped:

| `Run` returned | Do this |
|---|---|
| the context's error | nothing, you stopped it; call `Run` again to continue |
| `ErrResyncRequired` | call `Run` again once; if it returns the same error, the replica needs a new copy of the data |
| `ErrFenced` | the replica was promoted; do not ship to it again |

Test the last two with `errors.Is`.

## 3. Promote the replica

Choose an epoch above the source's `Config.Epoch` and above the replica's own
epoch. For a first promotion with neither set, use 1. Keep the epoch: you need
it to fence the old primary.

### Planned cutover

To promote with nothing lost and no transaction split:

1. Stop every source write (see [Fence the old primary](#4-fence-the-old-primary)).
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

Step 5 in code:

```go
p, err := sh.Promote(ctx, 1)
if err != nil {
	return err
}
log.Printf("promoted at epoch %d, applied revision %d", p.Epoch, p.AppliedRevision)
```

`clientStore` from step 1 accepts writes from then on.

### Unplanned failover

An unplanned failover, with the source unreachable, promotes what has been
applied: the replica may lack the source's last changes and, where a revision
can be split, may hold part of its last transaction.

Fence the old primary as soon as you can reach it, and keep clients away from
it until then. `Promote` returns a `FenceError` if the epoch is not high enough;
nothing changes, so call it again with a higher one.

## 4. Fence the old primary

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

```go
// fence is the *replica.Fence the old primary's writers were built from.
if err := fence.Raise(ctx, p.Epoch); err != nil {
	return err
}
```

### Going back to the old primary

There is no failback command. To ship the other way, create a new shipper with
the promoted database as its source and a new, empty store as its replica. Set
`Epoch` to the promoted epoch, so the next promotion must use a higher one. The
[compaction and seeding](#compaction-and-seeding) limits apply again.

Do not ship into a store that already holds a fencing epoch under `EpochKey`,
such as an old primary whose fence you raised under the default key. The
shipper treats it as promoted, and `Run` returns a `FenceError` at once.
