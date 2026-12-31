Added:

- **A test lists every tenant record in a system store (#2727).** It runs a
  three-node cluster with a tenant of each isolation type, uses each one end to
  end, and reads the system shard, the vector and time-series shards' names and
  each node's own seal store and data directory. It fails when a key or value
  names a tenant and no table lists the key: either the closed list of records
  that stay in the system tenant, or the list of records still to be moved. It
  fails as well when a record on the second list is no longer found, so the
  list shrinks with each record that moves.
