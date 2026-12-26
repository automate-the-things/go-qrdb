Fixed:

- **An isolated tenant's replicated audit trail lives in its own home group (#2729).**
  In a cluster, a `barrier`, `volume` or `raft` tenant entitled to replicated
  audit has its trail written to, and read from, the tenant's home group, under
  the tenant's own barrier. A `barrier` tenant's trail was in the system shard;
  a `volume` or `raft` tenant's was refused. While the tenant's barrier is
  sealed, or its home cannot serve, the trail is refused and nothing goes to
  the system shard. Events already appended for a `barrier` tenant are not
  moved: they stay in the system shard, and the tenant's queries read the new
  trail. A standalone node is unchanged.
