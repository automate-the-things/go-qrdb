Fixed:

- **`CREATE UNIQUE INDEX` over duplicate values is refused (#3135).** The
  statement, and `ALTER TABLE ... ADD UNIQUE INDEX`, used to succeed when rows
  of the table already shared a value, and a lookup through the index then
  returned only one of them. It now fails with the duplicate-key error (1062)
  and leaves no index behind. Any other `CREATE INDEX`, and the index a foreign
  key adds, is also taken out again when its build fails. An index that was
  already built over duplicates stays wrong until it is dropped and created
  again; the new `CREATE UNIQUE INDEX` is refused until the duplicates are gone.
