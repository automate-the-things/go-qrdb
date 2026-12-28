Fixed:

- **An index lookup returns only the records of the given value (#3625).** In
  a text index that is not in key order, a lookup of `x` also returned the
  records of `x:a`, and a unique index refused `x` while another key held
  `x:a`. A value or a key that contains `:` no longer matches another value.
  Stored index entries do not change.
