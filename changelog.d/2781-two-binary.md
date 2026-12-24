Fixed:

- **A node without a cluster records its data features (#2781).** `qrdbd` in
  standalone mode or as a single raft node without a transport, the Go SDK's
  standalone server and the desktop server now record `timeseries-data`,
  `vector-data` and `vlog-data` in the data directory's activation ledger
  before that feature's first write. Before, they recorded nothing, so a build
  without the tag started on a directory that held the feature's data.
