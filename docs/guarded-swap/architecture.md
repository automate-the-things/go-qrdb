# Guarded Swap — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

`sdk.GuardedSwap` is the optimistic compare-and-set loop over the transaction
plane: read a record, decide what it should become, and write that only if the
record has not moved underneath the decision.

## Problem

Claims and lease stores in downstream consumers need the same loop, differing
only in the refusal predicate. Each independent implementation of one
concurrency protocol is another opportunity to get it subtly wrong, and the
failure mode of getting it wrong is a lost update that nothing reports.

The naive shape a consumer reaches for is read → decide → write. That is not a
compare-and-set: two callers read the same value, both decide, and both write,
and the second silently discards the first.

## Shape chosen

**A linearizable read, then one guarded transaction per attempt.**

```
GetRevision(key)                    <- value and ModRevision together
compares:   [guard on the record as read]
successOps: [Put(key, decided value)]
```

An attempt that **wins** costs one transaction: the guard and the write travel
together, so the whole swap is a read and a write rather than the hand-rolled
read, write and confirming re-read. An attempt whose guard is **refused** costs
one further read, because the record that beat it has to be read back before
the next decision.

### It needs an MVCC state machine

Both halves of the loop use revisions: `GetRevision` reads them, and the guards
compare them. Only `raft.sm_type: mvcc` keeps revisions, and it is not the
default (`pebble` is). On any other `sm_type` the first `GetRevision` fails, so
`GuardedSwap` returns that error before it calls `Decide` and writes nothing. A
standalone node always runs the MVCC engine. The `sm_type` table in
[../run-modes/architecture.md](../run-modes/architecture.md) lists what each
type carries.

A caller on another state machine uses the single-key guarded verbs
`PutIfAbsent`, `CompareAndSwap` and `CompareAndDelete`, which every `sm_type`
serves; see [../key-value/api.md](../key-value/api.md) "The guarded write
verbs".

### Why the read is not part of the transaction

The obvious optimisation — `failureOps: [Get(key)]`, so a refused guard reports
what beat it in the same round trip — is not taken. A transaction branch can
read (see [transactions](../transactions/architecture.md)), but only on an MVCC
state machine and only once the cluster feature `transaction-reads` is active;
before then the whole transaction is refused. GuardedSwap must work on a
cluster that has not activated the feature, so its reads go through
`GetRevision`, a linearizable point read that needs no cluster feature and
returns the value and its `ModRevision` together, so it costs nothing the guard
needs. `GetRevision` is itself an MVCC read: on a shard that does not run
`raft.sm_type: mvcc` it is refused with `service.MVCCBackendRequiredError`, so
GuardedSwap needs the MVCC state machine too.

`sdk/go/guardedswap_service_test.go` exercises the loop against the real
`TransactionService` and `MVCCKVService`, and shows that the service answers a
read in either branch on MVCC; the transaction-plane fakes in
`sdk/go/guardedswap_plane_test.go` refuse reads, so a GuardedSwap that began
reading through a transaction would fail there.

## Decisions

### The swap guard is ModRevision, not the value bytes

A value guard admits the ABA case: a record that goes A → B → A between the
read and the swap satisfies a compare against A, so the write lands on top of a
state `Decide` never saw. That is safe only for records whose value moves
monotonically — a property of the **caller's** data that this package cannot
check.

A helper that is unsafe unless the caller happens to hold the right kind of data
is a trap, not a default. `GuardOnValue` is for a caller-supplied `SwapPlane`
whose transactions do not evaluate `CompareModRevision`. It does not make a
non-MVCC `sm_type` usable: the read still needs revisions, and an absent record
is still guarded on `CompareCreateRevision`.

### An absent record is guarded on CompareCreateRevision == 0

"This key does not exist" is a statement the state machine can evaluate
exactly. Comparing against an empty value cannot distinguish an absent key from
one holding no bytes.

### It fails closed, and distinguishes the two ways a loop fails to terminate

`SwapContendedError` — the attempt bound was reached and the record moved every
time. Genuine contention.

`SwapStalledError` — the guard was refused while the record did **not** move.
Reported on the first refusal rather than retried, because the next attempt
would build an identical guard against an identical record and be refused
identically. Spinning to the bound would report contention for a fault, and hide
that the `SwapPlane` is not honouring the guard. A qrdb server that cannot
evaluate a compare target does not cause a stall: it refuses the transaction
with an error.

Neither is returned when a write landed, so a caller receiving either knows the
record is unchanged by that call.

### The decision belongs to the caller, the protocol does not

`Decide` returns write / done / lose. That is the whole extension point, and it
is what lets one implementation serve both consumer classes: a no-retry claim
returns `SwapLose` the moment it sees the record occupied, while a retrying
lease store returns `SwapWrite` until a higher generation is installed.

`Decide` must be a pure function of what it is shown. GuardedSwap may call it
several times, and calling it is not a commitment to write.

## Boundaries

Owned here: the loop, the guard construction, the terminal error vocabulary.

Not owned here: what a record means, whether it is monotonic, and how it is
encoded. Those are the caller's, and the helper deliberately takes and returns
raw bytes rather than inventing an encoding it would then have to version.

## Related

- [../distributed-locks/](../distributed-locks/) and
  [../18-distributed-locking.md](../18-distributed-locking.md) — the lock
  primitives built on the same transaction plane.
- [../key-value/api.md](../key-value/api.md) — the single-key guarded verbs:
  one compare against the value, decided in the state machine, on every
  `sm_type`.
- `kvstore.AtomicKVStore.CompareAndSwap` — the in-process compare-and-swap the
  server's own stores use. It is a different surface, not an alternative to
  this one: it guards a store write on the key-value store, comparing the
  stored value bytes and never creating an absent key, while this helper guards
  a transaction on the transport plane by revision; see
  [../secondary-indexes/](../secondary-indexes/).
