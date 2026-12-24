Added:

- **The index service reads an index one page at a time (#2570).**
  `index.IndexServicer` has a new method, `Page`, which takes an
  `index.IndexPageRequest` and returns an `*index.Page`: at most the requested
  number of entries, in value then key order, and the position the next page
  continues from. A limit outside 1 to `index.MaxPageLimit` is refused before
  anything is read. In a named database, entry keys and page errors carry no
  namespace prefix, and a position of another database's index is refused. An
  implementer of `index.IndexServicer` outside this repository must add the
  method. No transport, SDK client or CLI command serves it yet.
