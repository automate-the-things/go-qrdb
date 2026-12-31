Fixed:

- **`Store.ReloadFloors` takes up the floors of single keys (#3863).**
  After an import into an open store and a reload of its floors, a read at an
  older revision of a key whose history was erased is refused as compacted. It
  used to answer "not found" until the store was opened again. No restore path
  calls the reload yet.
- **A compaction of a prefix counts only the floors of prefixes (#3863).** The
  floor of a single key spelled like the prefix, or that of the node keyspace,
  no longer refuses the compaction, and the change-log entries of longer keys
  below such a floor are removed with it.
