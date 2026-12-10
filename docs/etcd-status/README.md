# etcd Status

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The etcd listener's `Status` RPC reports real values, so a client that detects etcd features from the version string enables them. It reports the group that serves the database, not the node as a whole. It stays under the `qrdb_etcd` build tag.

## Acceptance

The etcd `Status` RPC reports the implemented etcd API version, the database size, and the Raft term and index of the group serving the database.
