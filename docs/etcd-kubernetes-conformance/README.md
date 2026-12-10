# etcd listener verified with Kubernetes

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Proof that the etcd listener backs `kube-apiserver`: the upstream storage and integration tests run against a three-node go-qrdb through the listener, with a linearizability check under leader kills, for each supported Kubernetes minor version. The suites run as a scheduled job outside the pull-request budget, as test-only code under a test build tag. Until this row is shipped, `kube-apiserver` is not a supported client of the listener ([etcd-compatibility/api.md](../etcd-compatibility/api.md#kubernetes)).

## Acceptance

A scheduled job runs the upstream Kubernetes API-server storage tests and Kubernetes integration tests against a three-node go-qrdb through the etcd listener, and a linearizability check under leader kills, for each supported Kubernetes minor version; all pass.
