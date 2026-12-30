Fixed:

- **A batch or transaction that breaks a unique index is refused as a conflict
  on the `pebble` state machine (#3420).** It stopped the shard before. The set
  is now checked in op order before anything is written, as on `mvcc`: the
  refused set writes nothing, the next command applies, and a value an earlier
  op of the set releases may be taken by a later one.
