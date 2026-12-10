# etcd Range, DeleteRange and Put semantics

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The read and write RPCs of the etcd listener ([etcd-compatibility/](../etcd-compatibility/)) answer as etcd's do, so a client that builds a consistent list from a range and its header revision gets one. It builds on the atomic, one-revision transaction of row etcd-txn. It changes nothing outside the etcd listener and stays under the `qrdb_etcd` build tag.

## Acceptance

Through the etcd listener, `Range` answers at the revision it read, honours `revision`, `limit` with `more` and `count`, and `serializable`; `DeleteRange` is one entry at one revision; `Put` returns `prev_kv` from the same entry.
