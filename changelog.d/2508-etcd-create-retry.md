Fixed:

- The etcd integration tests no longer fail when a database create on a freshly healthy three-node cluster is refused while the `cluster-shard-ids` cluster feature is still activating (#2508); only that refusal is retried.
