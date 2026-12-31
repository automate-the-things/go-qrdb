Fixed:

- **`Store.ReloadFloors` takes up the floors of single keys (#3863).**
  After an import into an open store and a reload of its floors, a read at an
  older revision of a key whose history was erased is refused as compacted. It
  used to answer "not found" until the store was opened again. No restore path
  calls the reload yet.
