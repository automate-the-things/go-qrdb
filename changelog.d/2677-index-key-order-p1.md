Fixed:

- **The revised value-ordered index create stays atomic and exact on every
  engine (#2677).** On the Pebble state machine, the index writes of the
  entries ahead of a revised rebuild in the same apply commit with the
  rebuild, or not at all. The KV engine refuses the revised create with a
  typed capability error, because it records no index definition. On the MVCC
  engine, a revised unique create over records that hold a value twice is
  refused as a conflict, and writes neither an index nor a catalog record.
  The index-key-order gate stays off by default.
