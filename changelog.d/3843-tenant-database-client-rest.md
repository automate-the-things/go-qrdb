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
