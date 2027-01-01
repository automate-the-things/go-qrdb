Changed:

- **The first SQL write records `sql-data` (#2781).** A node that keeps an
  activation ledger records `sql-data` in it before the first table, view,
  sequence, index entry, row, grant or database collation is applied, also in
  a database with a store of its own. A data directory that never held SQL
  data stays readable by a build without `qrdb_sql`. Reads record nothing, and
  a SQL write whose feature cannot be recorded is refused. On a standalone
  node a compare-and-swap, or a transaction with SQL data in one branch,
  records it only when the condition chooses the SQL write. On a cluster, SQL
  writes are refused until the cluster activates the feature, which it does by
  itself once every member supports it. Until then an import that holds a SQL
  row fails as a whole and stores no row, also when it is not transactional. A
  prefix move counts as a SQL write when a key it moves becomes a SQL key. A
  source of more than 4096 keys, or one that keeps changing during the move,
  counts as one that holds such a key.
