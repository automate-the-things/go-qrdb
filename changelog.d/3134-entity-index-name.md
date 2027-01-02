Fixed:

- **An indexed SQL query on an entity table returns its rows (#3134).** The
  table asked for the index by the field's JSON name, which no index has, and
  the query failed with `IndexLookupError`. It now uses the name the DAO
  registers. A query for `NULL` no longer leaves rows out, a failed read of an
  indexed row fails the query, and a node without an index subsystem scans.
