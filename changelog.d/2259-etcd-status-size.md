Fixed:

- **etcd `Maintenance.Status` sizes the database once per revision, with every key (#2259).** It used to walk the whole keyspace on every poll, and its eight-`0xff` end bound left out keys starting with eight `0xff` bytes. The size walk now ends above every key a client can write (`protocol.MaxClientKeyLength`+1 bytes of `0xff`), and Status reads the current revision with a one-key read first, walking the keyspace only when that revision changed since the last walk. `DbSize` and the header revision still come from one revision.
