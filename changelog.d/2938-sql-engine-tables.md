Changed:

- **The unserved SQL engine tables are withdrawn (#2938).** `qrdb_ts_datapoints`, `qrdb_ts_metrics`, `qrdb_vector_namespaces` and `qrdb_vector_vectors` answered every query with no rows, whatever the engine held. `SHOW TABLES`, `information_schema` and `pg_catalog` no longer list them, and a statement on one is an error that names the engine: MySQL 1235 (SQLSTATE 42000), PostgreSQL SQLSTATE 0A000. The time-series and vector engines are not readable over SQL; read them through their own APIs. The four names stay reserved: `CREATE TABLE` and `RENAME TABLE` refuse them.
