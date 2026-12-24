Fixed:

- **A revised unique index create refuses duplicates only under its own
  command form (#2752).** The refusal of a unique value-ordered create over
  records that hold a value twice now needs the flag
  `protocol.IndexCreateFlagKeyOrderUnique` (`IndexCreateOptions.KeyOrderUnique`),
  which the index service proposes only once every member has the cluster
  feature `index-key-order-unique`. A revised create without it skips the
  second record of the value, as v0.59.1-alpha does, so members of both
  releases keep equal state. The Pebble store state machine now refuses such
  a create under the flag too, as both engines do.
