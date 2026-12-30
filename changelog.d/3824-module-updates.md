Changed:

- **Module requirements are current (#3824).** connect v2.2.0, bloom v3.7.3,
  go-mysql-server v0.22.0, mapstructure v2.6.0, psql-wire v0.20.1, mcp-go
  v1.10.0, etcd v3.7.5, x/mod v0.44.0, x/tools v0.54.0, grpc v1.86.0 and
  go-pkcs12 v0.8.0. go-mysql-server now keeps system variables per engine, so
  `SET GLOBAL` on one SQL engine no longer changes another in the same process.
  A syntax error is MySQL error 1064 (SQLSTATE 42000), and the in-process
  `database/sql` driver returns it as a `*mysql.MySQLError`.
