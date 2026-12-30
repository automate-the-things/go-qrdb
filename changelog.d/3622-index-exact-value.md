Fixed:

- **An index lookup returns the keys of exactly the given value (#3622).** On a
  text index without key order, a lookup of `x` also returned the keys whose
  value is `x:a`, and a unique index refused `x` for one key while another held
  only `x:a`. Stored entries do not change.
