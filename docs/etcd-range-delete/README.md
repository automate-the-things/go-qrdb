# etcd Range, DeleteRange and Put semantics

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The read and write RPCs of the etcd listener ([etcd-compatibility/](../etcd-compatibility/)) answer as etcd's do, so a client that builds a consistent list from a range and its header revision gets one. It builds on the atomic, one-revision transaction of row etcd-txn. It changes nothing outside the etcd listener and stays under the `qrdb_etcd` build tag.

## Acceptance

Through the etcd listener, `Range` answers header, keys, `count` and `more` from one read at one revision; honours `revision` (for a single key and for a range), `limit`, `sort_order`, `sort_target` and the minimum and maximum mod-revision and create-revision bounds; serves `serializable` from the local replica; answers a compacted revision with etcd's compacted error and a revision ahead of the store with etcd's future-revision error. `RangeStream` answers `Unimplemented`, so a client falls back to paging. `DeleteRange` is one entry at one revision and reports the keys actually deleted (0 for an absent key). `Put` returns `prev_kv` from its own entry and honours `ignore_value` and `ignore_lease`. Proved with the upstream etcd client in the integration suite.
