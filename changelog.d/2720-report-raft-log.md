Added:

- **The protection report states whether a tenant's Raft log is encrypted
  (#2720).** `Reporter.TenantStore` in `pkg/protection` reads it from the
  barrier each of the tenant's logs is written through: the node's, or the
  tenant's own for a dedicated log. No API, SDK or CLI serves the report yet.
