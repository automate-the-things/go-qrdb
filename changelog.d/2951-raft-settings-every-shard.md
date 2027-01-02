Fixed:

- **The per-shard `raft` settings reach every shard (#2951).** `lease_read`, `check_quorum` and `max_in_mem_log_size` now hold for the shards of isolated tenants as for the system shard, and `snapshot_entries` and `compaction_overhead` also for volume tenants. An embedded node's shards take `lease_read` and `check_quorum` too, both on by default. A linearizable read of a database with its own shard no longer pays a heartbeat round while the leader's lease holds. A node with `check_quorum: false` needs `lease_read: false`, or go-quicraft refuses its shards, embedded nodes and tenant shards included.
- **The read levels and write modes are described as the code serves them (#2951).** `strong`, `linearizable` and `lease_read` share one read path, `follower_read` makes no ReadIndex round trip, and `wal_durable` and `batched` are served exactly like `sync`.

Changed:

- **`server.TenantInfraConfig` takes the `raft` section (#2951).** The field `Raft` replaces `SnapshotEntries` and `CompactionOverhead`, and the option `WithSnapshotSettings` is gone.
