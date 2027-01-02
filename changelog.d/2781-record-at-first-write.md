Changed:

- **A data feature is recorded by its first write, not at start-up (#2781).**
  A node without Raft records `timeseries-data`, `vector-data` and `vlog-data`
  in its data directory's activation ledger, each before that feature's first
  write is applied. The start of the node records none of them, so a data
  directory that never held time-series, vector or verifiable-log data stays
  readable by a build without the tag. A write whose feature cannot be
  recorded is refused. On a cluster, such a write is refused until the cluster
  activates the feature.
