Fixed:

- **The Go SDK's tenant database client works for the system tenant (#3843).**
  The server reports the owner of a system tenant's database as an empty
  tenant ID, which `TenantDatabaseClient` took for another tenant's: every
  operation on it returned `TenantDatabaseAccessDeniedError`, and a list left
  it out. The client now applies the server's ownership rule.
- **A REST database create accepts `tenantId` in that spelling only (#3843).**
  Another case of it, such as `tenantID`, is refused with 400 as an unknown
  member.
- **A create over plain HTTP that carries a barrier passphrase always returns
  `BarrierSecretRequiresTLSError` (#3843).** The SDK's REST client returned
  `ConfigError` when the request also set `Mode` or `Connection`.
- **`GET /v1/databases/{name}/info` reads one database, a database named `list`
  included (#3843).** It answers as `GET /v1/databases/{name}` does, with the
  permission `databases:read`; `GET /v1/databases/list` stays the listing. The
  Go SDK's REST client reads a database named `list` there.
- **A repeated drop of a system tenant's database finishes one that stopped
  part way (#3843).** It runs the same checks as the first drop.
