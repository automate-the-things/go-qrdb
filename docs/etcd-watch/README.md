# etcd watch semantics

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Scope

The etcd listener's `Watch` serves the options a watch-cache client depends on: key ranges, previous values, filters, progress notifications and replay from a start revision without gaps or reordering. A lease expiry is visible to watchers as delete events. It stays under the `qrdb_etcd` build tag and changes no other transport's watch.

- [api.md](api.md): requests, responses, refusals and cancellations.
- [engineering.md](engineering.md): options, intervals, errors, configuration and tests.
- [user.md](user.md): watching with `etcdctl` and the Go client.

The listener itself, its TLS and its authorization are in [etcd-compatibility](../etcd-compatibility/api.md). The watch hub is in [watch](../watch/architecture.md).

## Acceptance

An etcd watch from a revision honours `range_end` as a range, require-leader, `prev_kv`, `filters`, `fragment` and `progress_notify`, and replays from `start_revision` in revision order with every event of a revision in one response. A `ProgressRequest` is answered by each live watch of the stream, on its own watch ID and behind its queued events, with the revision the database has notified its watches of; a stream with no live watch gets no answer. No progress notification carries a revision ahead of the events already delivered on that watch. A `progress_notify` watch is sent a progress notification every 10 minutes, etcd's default, and also when its replay ends and, checked every 10 seconds, when the revision it can vouch for has advanced. `Created` carries the revision the watch registered at and `Canceled` the current revision; when a response needs the current revision and it cannot be read, or the listener has no MVCC service to read it from, the stream ends. `Canceled` is a watch's last response: no event of the watch follows it, and a create reusing the ID is answered after it. A revision's fragments reach the client together, with no other watch's response between them, and a revision cut short by the watch's end is not sent. A failed send closes the watch and ends the stream. A create naming the ID of a live watch on the stream is refused with `mvcc: duplicate watch ID provided on the WatchStream`, and an automatic ID is one no live watch holds. A watch that cannot answer a `ProgressRequest` is refused at create. An etcd watch running when a snapshot is recovered at another revision is cancelled: as compacted at the keys' compaction floor when there is one, else with the reason; other watches are unaffected. A require-leader stream ends with `etcdserver: no leader` when the group loses its leader. A watch on a compacted revision is cancelled with the compact revision. A lease expiry reaches an etcd watch as delete events with `prev_kv`. Proved with the upstream etcd client: in the integration suite against a running node, and against the listener over gRPC for the periodic progress notification (at a shortened interval), require-leader on leader loss, fragment reassembly beside a second watch on the same stream and the `Canceled` header revision. Other transports' watches keep one response per event: the revision stream is asked by the etcd listener alone.
