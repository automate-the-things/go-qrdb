# Coordination — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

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

Use this surface when several copies of your program must agree on something:
which one is in charge, what the current configuration is, or who owns a piece
of work.

## Before you start: can this node serve it?

A standalone node serves every verb on every storage backend, and expires leases
itself. A `qrdbd` raft node serves every verb only with `raft.sm_type: mvcc`
(`qrdbd start --sm mvcc`). The default `pebble` serves `Get`, `Put` and `Watch`,
and refuses `CompareAndSwap` and `AcquireLease`.
**Check, do not discover it at an election.**

```bash
qrdb admin capabilities --output json
```

`mvcc` and `lease` must be `true` to elect a leader, `mvcc` must be `true` to
claim with `CompareAndSwap`, and `watch` must be `true` to watch. A node with
`mvcc.enabled`, `lease.enabled` or `watch.enabled` set to `false` also reports
`false` there.

## First run from a shell

There is no `qrdb coordination` command. You can still try the pieces by hand
with the primitives the surface composes. This needs a running `qrdbd` node. The
examples use REST on the admin port, `63002`. REST uses TLS only, and the
`curl` commands need your CA and client certificate.

Check the node:

```bash
qrdb --transport rest --server https://127.0.0.1:63002 admin capabilities --output json
curl --cacert ca.pem --cert client.pem --key client-key.pem https://127.0.0.1:63002/capabilities
```

Grant a 30-second lease and note the `id` in the answer:

```bash
qrdb --transport rest --server https://127.0.0.1:63002 lease grant --ttl 30
curl --cacert ca.pem --cert client.pem --key client-key.pem \
  -X POST https://127.0.0.1:63002/lease/grant \
  -H 'Content-Type: application/json' -d '{"ttl": 30}'
```

Bind a key to the lease, then renew and inspect it. Replace `<id>` with the
lease id:

```bash
qrdb --transport rest --server https://127.0.0.1:63002 kv put service/indexer/leader me --lease-id <id>
qrdb --transport rest --server https://127.0.0.1:63002 lease keep-alive <id>
qrdb --transport rest --server https://127.0.0.1:63002 lease ttl <id>
curl --cacert ca.pem --cert client.pem --key client-key.pem \
  -X POST https://127.0.0.1:63002/lease/keepalive \
  -H 'Content-Type: application/json' -d '{"lease_id": <id>}'
```

Watch a prefix for one minute. Run this in a second terminal and write to the
prefix from the first:

```bash
qrdb --transport rest --server https://127.0.0.1:63002 watch --prefix fleet/ --timeout 60s
```

Let the lease run out, or revoke it with `qrdb lease revoke <id>`. The key
disappears with it.

If the node needs TLS or client certificates, add `--ca-file`, `--cert-file` and
`--key-file`. If the node needs credentials, supply the ones your deployment
requires.

The shell does not give you exclusivity, `Done()` or deadline tracking. For
those, use the SDK as shown below.

## Getting the surface

```go
coord, err := client.Coordination()
if err != nil {
	return err
}
```

Construction succeeds in **both** modes. It tells you nothing about what the
node will serve. That is what the capability check above is for.

## Task 1 — elect exactly one leader

Acquiring is exclusive. The first caller gets the key. Every other caller gets
`LeaseHeldError` until the holder releases it or its lease expires.

```go
lease, err := coord.AcquireLease(ctx, "service/indexer/leader", 30*time.Second)

var held *sdk.LeaseHeldError
switch {
case err == nil:
	// I am the leader.
case errors.As(err, &held):
	// Someone else is. This is a normal outcome, not a failure.
	// Wait and try again.
	return nil
default:
	return err
}
defer func() {
	// Release on a context of its OWN. By the time you unwind, the caller's
	// context may already be cancelled. Detaching from it must not mean
	// detaching from every deadline, or an unresponsive server holds your
	// shutdown open indefinitely.
	rel, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = lease.Release(rel)
}()
```

### Stop working the moment you stop leading

`lease.Done()` closes when you no longer safely hold the key, because it
expired or because you released it. **Wire it to whatever must stop.**

```go
work, stopWork := context.WithCancel(ctx)
defer stopWork()
go func() {
	<-lease.Done()
	stopWork() // ownership is over; abandon the work
}()
```

This is the whole reason the handle exists. A leader that keeps working after
`Done` closes is the split-brain case this surface is built to make detectable.

### Keep renewing, or you will lose it

Nothing renews for you. Reading or writing the key does not renew it either.

```go
ticker := time.NewTicker(10 * time.Second) // a third of the 30s TTL
defer ticker.Stop()
for {
	select {
	case <-work.Done():
		return nil // lost it, or shutting down
	case <-ticker.C:
		if err := renewWithRetry(ctx, lease, 3); err != nil {
			return err
		}
	}
}
```

```go
// renewWithRetry retries a failed keepalive AT ONCE rather than waiting out the
// interval. A failure confirms nothing and changes nothing. You still hold the
// key until your deadline, so the worst thing to do is sleep on it.
func renewWithRetry(ctx context.Context, l sdk.Lease, attempts int) error {
	var err error
	for range attempts {
		if err = l.Renew(ctx); err == nil {
			return nil
		}
		var lost *sdk.LeaseLostError
		if errors.As(err, &lost) {
			return err // ownership is over; Done has already closed
		}
		select {
		case <-l.Done():
			return err
		case <-time.After(200 * time.Millisecond):
		}
	}
	return err
}
```

## Task 2 — choose the TTL and the renewal interval

Your lease has a **deadline**. It moves only when a renewal is *acknowledged*,
and it is measured from when that renewal was **sent**. So the time that has to
fit inside the TTL is not your sleep. It is:

```
    the previous renewal's round trip
  + your sleep
  + however late your timer actually fired
  + this renewal's round trip
```

**Both round trips are in the budget.** A keepalive is a consensus proposal in a
cluster. Measure it on your own deployment rather than assuming it is small.

Renewals also *fail*. What you are really choosing the interval for is **how
many consecutive failed renewals you can absorb before the key is gone**. The
worked table is in
[engineering.md](engineering.md#renewal-cadence--the-arithmetic).

**Start at a third of the TTL.** Go shorter when losing the key mid-work is
expensive. The cost is linear in traffic, and each renewal is a round trip.

Three more things about the TTL itself:

- It is **rounded up to whole seconds**, with a floor of one second. Asking for
  1500 ms grants 2 s. Asking for 10 ms grants 1 s.
- **Do not go below about five seconds.** A 1-second lease leaves under half a
  second of renewal budget once two round trips are paid, with no tolerance for
  a single failure.
- **Expiry deletes the key.** The TTL is a durability parameter, not a hint.

## Task 3 — claim something exactly once

`CompareAndSwap` needs no lease, so a claim made this way never expires.

```go
// Claim: create only if absent. The first caller wins.
ok, err := coord.CompareAndSwap(ctx, "claim/task-1", nil, []byte(myWorkerID))
if err != nil {
	return err
}
if !ok {
	// Someone else claimed it. A normal outcome, not an error.
	return nil
}
```

```go
// Advance: swap only if the key exists AND still holds what you expect.
ok, err := coord.CompareAndSwap(ctx, "state/pipeline", []byte("staged"), []byte("live"))
```

Two things to know:

- **`ok == false` is not an error.** It means the precondition lost, which is
  the point. Handle it as an outcome. `err` is nil.
- **A nil `expect` and an empty `expect` are different.** `nil` means "create
  only if absent". An empty (but non-nil) slice means "the key exists and its
  value is empty". Passing an empty slice will *not* create the key.

Do not use `Get` to tell an empty value from a missing key: over gRPC, Unix and
QUIC both read as `nil`.

Use this to **fence** your writes, too. If the state a leader protects lives in
qrdb, make every write a `CompareAndSwap` rather than a `Put`. The store then
refuses a stale leader's write instead of relying on convention.

## Task 4 — watch a prefix for changes

```go
watchCtx, stopWatch := context.WithCancel(ctx)
defer stopWatch() // ALWAYS: this is what ends the watch

w, err := coord.Watch(watchCtx, "fleet/")
if err != nil {
	return err
}

for ev := range w.Events() {
	switch ev.Type {
	case sdk.EventPut:
		apply(ev.Key, ev.Value) // ev.Revision is the revision it committed at
	case sdk.EventDelete:
		forget(ev.Key) // ev.Value is nil on a delete
	}
}
```

### Then find out why it ended — this part is not optional

The channel closing means the watch is over. It does not say **why**, and the
reasons need different responses.

```go
switch err := w.Err(); {
case err == nil:
	// The server closed the stream cleanly. Nothing was missed.
	// Re-establish if you still want a watch.
case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
	// You ended it. Orderly shutdown; nothing to do.
case errors.As(err, new(*transport.CapabilityUnsupportedError)):
	// This node serves no watch. Retrying will not help.
case errors.As(err, new(*transport.WatcherLimitError)):
	// The node has no free watcher slot. Try again later.
default:
	// THE SERVER ended it. You may have missed changes.
	// Reconcile against current state with Get before you resume.
	// Do NOT just re-establish and carry on.
}
```

`Watch` itself can return the same two typed errors, from
`github.com/jeremyhahn/go-qrdb/sdk/go/transport`. The realistic reason for the
last branch is that **you fell behind**. The server never blocks its commit path
waiting for a slow watcher. It drops one instead. So a consumer that reads
slowly causes its own disconnection.

**Keep the loop fast.** The event channel is unbuffered. Do the slow work
somewhere else:

```go
for ev := range w.Events() {
	select {
	case myQueue <- ev: // hand off immediately
	case <-watchCtx.Done():
		return
	}
}
```

Two limits to plan around:

- **The watch is live-only.** There is no way to resume from a revision through
  this surface, so "reconcile with `Get`" is the recovery, not "replay". (The
  `qrdb watch --start-revision` flag is a separate primitive, not part of this
  surface.)
- **`ev.PrevValue` is best effort.** This surface does not ask the server for
  previous values, so do not build on it.

## Troubleshooting

| What you see | What it means | What to do |
|---|---|---|
| `LeaseHeldError` from `AcquireLease` | someone else holds the key | you are a follower. Back off and retry; this is not a failure |
| `LeaseHeldError` **forever**, and nobody is alive to hold it | expired leases are not being swept on this deployment | this is a server-side composition problem, not a client one. The expiry sweep must be running; see [../leases/](../leases/) |
| `LeaseExpiredBeforeBindError` from `AcquireLease` | the lease was granted, but it expired before the key could be bound, because the two round trips took longer than the TTL | the key was not bound and nothing leaked. Acquire again. If it recurs, the TTL is too short for the deployment's round trips: lengthen it |
| `LeaseLostError` from `Renew` | the keepalive was accepted, but **too late**, after your deadline had passed | stop working. `Done` is already closed. Do **not** treat it as success. Then shorten your renewal interval; this is the symptom of a cadence that is too slow |
| `Renew` returns a timeout / connection error | nothing was confirmed and nothing changed; you still hold the key until your deadline | retry **immediately**, do not wait out the interval |
| `Renew` returns `*transport.LeaseNotFoundError` (over REST, a `*transport.RequestError` with `StatusCode` 404) | the server no longer has your lease | stop working; do not retry. `Done` closes at the next liveness check |
| `Done` closed and you have no idea why | either the deadline passed without an acknowledged renewal, or the server said the lease is gone | fence first, diagnose second. Check renewal round-trip times against the TTL |
| `Done` closes while you were renewing on time | the round trips, not your sleep, ate the budget, or the host stalled past the TTL | measure the keepalive round trip. If it is large, lengthen the TTL or shorten the interval |
| `Release` returns an error | the revoke was not acknowledged, so the key may still be held | the lease is unchanged and `Done` is still open. **Retry the release** |
| `CompareAndSwap` returns `(false, nil)` | the precondition lost | this is an outcome, not an error; handle it |
| `*transport.CapabilityUnsupportedError` from `CompareAndSwap` or `AcquireLease` | the node's state machine keeps no revisions; `qrdbd` defaults to `pebble` | run the nodes with `raft.sm_type: mvcc`. Retrying will not help |
| `CoordinationUnsupportedError` | the client's transport lacks a part the surface needs, or an argument is nil | this is a wiring error: fix the client setup |
| `WatcherLimitError` from `Watch` or `Err()` | every `watch.max_watchers` slot on the node is held | retry later, or have the operator raise the limit |
| A watch ends with any other non-nil, non-context `Err()` | the server dropped you; you may have missed changes | reconcile with `Get`, then re-establish. If it recurs, your consumer is too slow |
| `Watch` events stop arriving but the channel stays open | there is nothing to report | idle is not dead. Only a closed channel means the watch is over |

## Three mistakes to avoid

**Do not treat a late acknowledgement as success.** `Renew` returning
`LeaseLostError` means the server accepted your keepalive *after* you had
already been told you lost the key. It is stale news. Acting on it puts you back
to work on a key someone else may now own.

**Do not sleep after a failed renewal.** A failure confirms nothing. Your
deadline is still running, and every second you wait is one you could have spent
retrying.

**Do not assume `Done` stops your work.** It closes a channel. Whatever must
stop has to be listening.
