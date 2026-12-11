# etcd Status

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The etcd listener's `Status` RPC reports real values, so a client that detects etcd features from the version string enables them. It reports the group that serves the database, not the node as a whole. It stays under the `qrdb_etcd` build tag.

## Acceptance

The etcd `Status` RPC reports an etcd server version at or above the minimum the supported Kubernetes minors require (one named constant), the database size, the serving group's Raft term and applied index, and the group's actual leader; `MemberList` reports the serving group's members. Proved with the upstream etcd client in the integration suite.
