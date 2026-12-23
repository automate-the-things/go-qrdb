Fixed:

- **Rebuilding index `a` no longer deletes the entries of index `a:b`
  (#2825).** The two names share one key range, so a create that rebuilt
  either one, at the ordered encoding, another value type or another key
  scope, or as the first strict create of a unique index, cleared entries of
  the other. Once every member has the cluster
  feature `index-name-ranges`, such a create is refused as a conflict naming
  the other index, before anything is cleared. To rebuild, drop both indexes
  and create them under names where neither is the other followed by `:`.
  Dropping only one of them still clears entries of the other.
