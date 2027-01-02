Fixed:

- **A snapshot restore replaces the data and its index entries in one commit
  (#1821).** On the Pebble store, a restore that fails before that commit, on a
  snapshot cut short for example, leaves the replica's records and indexes as
  they were. An index created without a value-ordered definition is filled from
  the restored records at the key prefix and type this replica holds it with,
  so it has an entry for every live record and none for a deleted one. When
  the commit or a step after it fails, the replica refuses reads and writes
  with the cause until a restore or a reopen succeeds.
