Fixed:

- **The revised value-ordered index create stays atomic and exact on every
  engine (#2677).** On the Pebble state machine, the index writes of the
  entries ahead of a revised rebuild in the same apply commit with the
  rebuild, or not at all. The KV engine records the revised create's
  definition in the index catalog and writes it with the rebuilt entries in
  one storage batch, so a failed write leaves neither; a revised unique create
  over records that hold a value twice is refused there too. On the MVCC
  engine, a revised unique create over records that hold a value twice is
  refused as a conflict, and writes neither an index nor a catalog record.
  The index-key-order gate stays off by default.
