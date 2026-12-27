# Guarded Swap — Engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Where it lives

| file | holds |
|---|---|
| `sdk/go/guardedswap.go` | the loop, guard construction, the `SwapPlane` contract |
| `sdk/go/guardedswap_errors.go` | the four terminal error types |
| `sdk/go/guardedswap_plane_test.go` | an in-memory transaction plane that evaluates compares atomically |
| `sdk/go/guardedswap_test.go` | the behavioural and race tests |
| `sdk/go/guardedswap_service_test.go` | the same loop against the REAL transaction and MVCC services |

## The loop

1. Read the record with `GetRevision`, which returns the value and its
   `ModRevision` together. A missing key (`*transport.KeyNotFoundError`, or a
   nil record) is absence, not failure.
2. Call `Decide`. Stop on `SwapDone` / `SwapLose` / an error.
3. Build the guard — `CompareCreateRevision == 0` when absent, otherwise
   `CompareModRevision == readRevision` (or `CompareValue` under
   `GuardOnValue`).
4. Execute `{guard, OpPut(write)}` with **no failure ops**. Success returns.
5. On refusal, re-read with step 1's call and go to 2.

Step 4 carries no failure branch. A transaction branch can carry reads only
when the `transaction-reads` feature is active on an MVCC state machine, and the
helper must work on a cluster that has not activated the feature, so it reads
back through `GetRevision` instead; see [architecture.md](architecture.md).
`opts` go to the transaction in step 4, not to the reads. Steps 1 and 5
deliberately share one code path (`swapRead`), so the initial read and the
read-back resolve absence
identically — otherwise the progress precondition below would be comparing two
different things.

## The progress precondition

Between step 5 and step 2 the loop checks that the record actually **moved**. If
the guard was refused and the record is byte-identical with the same revision
and the same existence, retrying cannot change the outcome — the next attempt
builds the identical guard against the identical record. That is
`SwapStalledError`, reported immediately.

Without it the loop spins to `MaxAttempts` and reports *contention*, which sends
whoever is debugging it to look for competing writers that do not exist.

## Configuration

The helper reads no configuration file, flag or environment variable. A
`qrdbd` raft node must run `raft.sm_type: mvcc` (default `pebble`); a standalone
node needs no setting. See [architecture.md](architecture.md).

The one tunable is per call: `GuardedSwapRequest.MaxAttempts`, defaulting to
the `DefaultSwapAttempts` constant (8).

## Persistence

None of its own. The record is the caller's key in the MVCC store, written
only by the guarded transaction; the helper keeps no state between calls.

## Observability

None of its own: it emits no metric, log line or span. Each attempt is one
`GetRevision` and one transaction, which the server observes as those calls.
`GuardedSwapResult.Attempts` and the `Attempts` field of `SwapStalledError` and
`SwapContendedError` are the caller's view of the retry count.

## Testing notes — read before adding tests here

**A race test over an in-process fake is vacuous unless the participants are
held at a barrier.** An in-memory plane is fast enough that each writer
finishes its whole read-decide-write cycle before the next one starts, so no
two are ever in flight and "exactly one winner" holds whether or not a guard
exists: without a barrier the test passes with the guard **removed entirely**.

`fakeTxnPlane.gateReads(n)` holds every initial read until all `n` have arrived,
so every writer decides against the same pre-write record and only the guard can
separate them. With the gate, deleting the guard fails the test.

Generalise it: any "exactly one winner" assertion over a fast in-process fake
needs a barrier that holds every participant at the read, or it is asserting the
scheduler's behaviour rather than the code's.

**Drive the stall and bound paths deterministically**, not by timing:
`refusingPlane` refuses every guard and serves whatever the test chooses —
an unchanging record for the stall, a changing one for contention — and the
tests assert the round-trip COUNT: a stall under `MaxAttempts: 25` costs one
transaction and two reads, not 25 transactions.

## Mutation checks that must keep failing

| mutation | test that must fail |
|---|---|
| remove the guard from the transaction | `TestGuardedSwap_NoRetryPredicateAdmitsExactlyOneWinner` |
| remove the progress precondition | `TestGuardedSwap_RefusedWithoutMovementIsAStall` |
| default a negative `MaxAttempts` | `TestGuardedSwap_RejectsAnUnusableRequest/negative_MaxAttempts` |
| drop `Revision` in a transport | `TestEmbeddedTx_PropagatesTheRevision` |

## Integration testing

`make integration-test-guarded-swap` runs `feature_gate_cluster_test.go`, which drives the feature-gate activation of guarded writes, not `sdk.GuardedSwap`: no integration test calls `GuardedSwap` itself. The helper is covered by the unit tests above, including `guardedswap_service_test.go` against the real services. The per-transport accounting, including every gap, is the `guarded-swap` row of [test/integration/COVERAGE.md](../../test/integration/COVERAGE.md).
