Fixed:

- **Rebuilding index `a` no longer deletes the entries of index `a:b`
  (#2825).** The two names share one key range, so a create that rebuilt
  either one, at the ordered encoding, another value type or another key
  scope, or as the first strict create of a unique index, cleared entries of
  the other. Once every member has the new cluster feature
  `index-name-ranges-rebuild`, such a create is refused as a conflict naming
  the other index, before anything is cleared; until then it rebuilds as
  before on every member. On the KV engine a compound index sharing the range
  is protected the same way. To rebuild, drop both indexes and create them
  under names where neither is the other followed by `:`. Dropping only one of
  them still clears entries of the other on the MVCC engine and the Pebble
  store; the KV engine keeps the entries of a dropped index in storage until a
  later create clears their range.
