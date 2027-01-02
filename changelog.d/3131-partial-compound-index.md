Fixed:

- **A query on the leading fields of a compound index returns its records
  (#3131).** On an embedded store, `A = ? AND B = ?` over a compound index on
  `(A, B, C)` returned no rows and no error. The planner now scans the index
  prefix; a query that names every field keeps the exact lookup.
