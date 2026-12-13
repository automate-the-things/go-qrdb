# etcd watch semantics

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The etcd listener's `Watch` serves the options a watch-cache client depends on: key ranges, previous values, filters, progress notifications and replay from a start revision without gaps or reordering. A lease expiry is visible to watchers as delete events. It stays under the `qrdb_etcd` build tag and changes no other transport's watch.

## Acceptance

An etcd watch from a revision honours `range_end` as a range, require-leader, `prev_kv`, `filters`, `fragment` and `progress_notify`, and replays from `start_revision` in revision order with every event of a revision in one response. A `ProgressRequest` is answered with the current revision, and no progress notification carries a revision ahead of the events already delivered on that watch. A `progress_notify` watch is sent a progress notification every 10 minutes, etcd's default. `Created` carries the revision the watch registered at and `Canceled` the current revision; a revision that cannot be read ends the stream. A create naming the ID of a live watch on the stream is refused with `mvcc: duplicate watch ID provided on the WatchStream`, and an automatic ID is one no live watch holds. A watch that cannot answer a `ProgressRequest` is refused at create. An etcd watch running when a snapshot is recovered at another revision is cancelled: as compacted at the keys' compaction floor when there is one, else with the reason; other watches are unaffected. A require-leader stream ends with `etcdserver: no leader` when the group loses its leader. A watch on a compacted revision is cancelled with the compact revision. A revision's fragments reach the client together, never interleaved with another watch's responses on the stream; no response for a watch follows its `Canceled`, and a reused watch ID's `Created` follows the old watch's `Canceled`; a failed send ends the stream and closes the watch. A listener serving watches without the MVCC service answers `Unavailable` rather than a revision 0. Other watch transports keep one response per event. A lease expiry reaches an etcd watch as delete events with `prev_kv`. Proved with the upstream etcd client in the integration suite.
