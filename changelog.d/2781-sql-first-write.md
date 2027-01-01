Changed:

- **The first SQL write records `sql-data` (#2781).** A node that keeps an
  activation ledger records `sql-data` in it before the first table, view,
  sequence, index entry or row is applied. A data directory that never held
  SQL data stays readable by a build without `qrdb_sql`. Reads record nothing,
  and a SQL write whose feature cannot be recorded is refused. On a cluster,
  SQL writes are refused until the cluster activates the feature, which it
  does by itself once every member supports it.
