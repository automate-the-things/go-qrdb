Changed:

- **The wrapped root key of a Shamir barrier names its algorithm (#2723).** The
  record moves to version 3: it carries an algorithm header, and the header is
  part of what the wrap authenticates. A version 2 record is refused and
  nothing is migrated, so a node whose Shamir barrier was keyed by an earlier
  release cannot be unsealed by this one and has to be initialized again.
