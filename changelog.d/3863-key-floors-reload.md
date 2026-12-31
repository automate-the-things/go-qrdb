Fixed:

- **A restore into a running store takes up the floors of single keys (#3863).**
  A read at an older revision of a key whose history was erased is refused as
  compacted at once. It used to answer "not found" until the store was opened
  again.
