Fixed:

- **A snapshot restore leaves every index complete, or changes nothing
  (#1821).** On the Pebble store, a restore cleared the data before it had
  read the snapshot, so a snapshot cut short left the replica empty until a
  later one arrived. An index created without a value-ordered definition kept
  the entries of the replica that sent the snapshot, which were wrong when
  that replica held the index at another key prefix or type, and could answer
  with deleted records. A restore now replaces the data and the index entries
  in one commit: one that fails before it leaves the replica as it was, and
  each such index is filled again from the restored records. When the commit
  itself fails, the replica refuses reads and writes with the cause until a
  restore or a reopen succeeds.
