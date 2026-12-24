Changed:

- **A data feature is recorded by its first write, not at start-up (#2781).**
  A standalone node no longer records `timeseries-data`, `vector-data` or
  `vlog-data` when it starts. It records each in its data directory's
  activation ledger before that feature's first write is applied, so a data
  directory that never held time-series, vector or verifiable-log data stays
  readable by a build without the tag. A write whose feature cannot be
  recorded is refused. On a cluster, such a write is refused until the cluster
  activates the feature.
