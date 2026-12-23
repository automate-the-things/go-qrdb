# etcd Status

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Scope

The etcd listener's `Status` RPC reports real values, so a client that detects etcd features from the version string enables them. `Status` and `MemberList` report the Raft group that serves the database, not the node as a whole. Both stay under the `qrdb_etcd` build tag.

- [api.md](api.md): requests, response fields and errors.
- [engineering.md](engineering.md): options, the serving group, the size walk and tests.
- [user.md](user.md): reading status with `etcdctl` and the Go client.

The listener itself, its TLS and its authorization are in [etcd-compatibility](../etcd-compatibility/api.md).

## Acceptance

The etcd `Status` RPC reports an etcd server version at or above the minimum the supported Kubernetes minors require (one named constant), the database size, the serving group's Raft term and applied index, and the group's actual leader; `MemberList` reports the serving group's members. Proved with the upstream etcd client in the integration suite.
