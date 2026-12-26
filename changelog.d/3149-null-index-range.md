Fixed:

- **A condition on an indexed nullable column no longer returns the rows that
  are NULL (#3149).** On a relational table, `IS NOT NULL`, `>`, `>=` and `<>`
  over an indexed column also returned the rows whose value is NULL, and a
  locking read locked them. They now select the same rows as without the
  index.
