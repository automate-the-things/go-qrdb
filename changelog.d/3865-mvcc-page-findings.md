Fixed:

- **An etcd limited range reads only what it answers (#3865).** A page
  enumerates its keys without their values, on object storage too, and loads
  the value of an entry it returns. A page of one key answers the key when a
  write and a compaction land while it is read.
- **A compaction writes the same state on every replica of a rolling upgrade
  (#3865).** The entry a compaction keeps also keeps its create revision,
  version and lease once every member supports the `compaction-keeps-metadata`
  feature; until then every replica discards them alike.
- **An entry whose lease is not recorded is not answered with another lease
  (#3865).** An entry kept by a compaction that discarded its metadata, and
  changed or deleted since, has no recorded lease. An etcd limited range that
  would answer it is refused as compacted: read at a newer revision. Any other
  read answers it with no lease.
