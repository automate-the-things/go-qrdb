# etcd listener verified with Kubernetes

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Scope

Proof that the etcd listener backs `kube-apiserver`: upstream Kubernetes and etcd test suites run against a three-node go-qrdb through the listener. The row is planned ([SPEC.md](../SPEC.md)): no test, build tag, make target or scheduled job for it exists, and there is no result to publish. Until it ships, `kube-apiserver` is not a supported client of the listener ([etcd-compatibility/api.md](../etcd-compatibility/api.md#kubernetes)).

The row makes no conformance or certification statement about Kubernetes itself. Its suites are test-only code under a test build tag, and their scheduled job is outside the pull-request budget.

## What is tested today

The integration suite drives the listener of a running daemon with the upstream etcd client (`go.etcd.io/etcd/client/v3`). None of these tests runs Kubernetes code.

| Behaviour the row depends on | Test in `test/integration` | Nodes |
|---|---|---|
| Of two clients racing a compare-and-swap `Txn` on one revision, exactly one wins | `TestEtcd_TxnCreateIfAbsentAndRace` | one |
| `Compact` at the current revision is accepted | `TestEtcd_Compact` | one |
| A watch from a compacted revision ends with etcd's compacted error | `TestEtcd_WatchCompacted` | one |
| `Status` reports the new leader after a leadership transfer | `TestEtcd_StatusLeaderAfterTransfer` | three |

Not tested through the listener:

- the API server's storage test helpers and integration tests, and etcd's robustness tests;
- the API server's compaction cycle, a compare-and-swap on its compaction key followed by `Compact`, raced by several API servers;
- linearizability under leader kills. The cluster verification harness checks linearizability under a leader kill over QUIC, gRPC or REST, not over the etcd listener ([cluster-verification/api.md](../cluster-verification/api.md)).

The requests the listener serves, and its limits and refusals, are in [etcd-compatibility/api.md](../etcd-compatibility/api.md#rpc-coverage).

## Acceptance

A scheduled job runs, against a three-node go-qrdb through the etcd listener, for each of the three newest upstream Kubernetes minors, none older than 1.36: the API server's storage test helpers, the API server integration tests, etcd's robustness tests, and a linearizability check under leader kills; all pass. The run covers the API server's own compaction cycle: a compare-and-swap transaction on its compaction key followed by `Compact(revision)`, raced by several API servers, of which exactly one wins, and the compaction a client requests is carried out. The only claim made from this row is the published result of a passing run.
