# etcd listener verified with Kubernetes

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Proof that the etcd listener backs `kube-apiserver`: the upstream API server storage test helpers and integration tests and etcd's robustness tests run against a three-node go-qrdb through the listener, with a linearizability check under leader kills, for each of the three newest upstream Kubernetes minors, none older than 1.36. The suites run as a scheduled job outside the pull-request budget, as test-only code under a test build tag. Until this row is shipped, `kube-apiserver` is not a supported client of the listener ([etcd-compatibility/api.md](../etcd-compatibility/api.md#kubernetes)). The row makes no conformance or certification statement about Kubernetes itself: its only output is the published result of a passing run.

## Acceptance

A scheduled job runs, against a three-node go-qrdb through the etcd listener, for each of the three newest upstream Kubernetes minors, none older than 1.36: the API server's storage test helpers, the API server integration tests, etcd's robustness tests, and a linearizability check under leader kills; all pass. The run covers the API server's own compaction cycle: a compare-and-swap transaction on its compaction key followed by `Compact(revision)`, raced by several API servers, of which exactly one wins, and the compaction a client requests is carried out. The only claim made from this row is the published result of a passing run.
