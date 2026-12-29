Fixed:

- **Replacing or dropping an index keeps the indexes that share its key range
  (#1821).** On the Pebble store, rebuilding or dropping an index `a` also
  deleted the entries of an index named `a:b`, which stayed listed and
  answered without them. Those indexes are now rebuilt from their records in
  the same step. If one of them cannot be rebuilt, the store logs the error
  and removes that index, so a query reports that it does not exist instead
  of returning an incomplete answer.
