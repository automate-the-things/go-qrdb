# etcd watch semantics

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The etcd listener's `Watch` serves the options a watch-cache client depends on: key ranges, previous values, filters, progress notifications and replay from a start revision without gaps or reordering. A lease expiry is visible to watchers as delete events. It stays under the `qrdb_etcd` build tag and changes no other transport's watch.

## Acceptance

An etcd watch honours `range_end`, `prev_kv`, filters, progress requests and `start_revision` replay, with all events of one revision in one response; a lease expiry emits delete events.
