Fixed:

- **The purge of a Raft database's shard survives a crash (#923).** When a
  node drops its replica of a database with its own Raft shard, a crash or a
  power loss could bring the dropped data back or leave part of it, and the
  shard's Raft log stayed in the node's shared WAL. The purge now first marks
  the shard's directory by renaming it, then removes the log and the
  directory, each step durable before the next. A purge that was cut short is
  finished when a shard of the same tenant next starts on the node. The other
  databases on the node keep their data.
