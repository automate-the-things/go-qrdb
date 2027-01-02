Added:

- **The protection report states whether a tenant's Raft log is encrypted
  (#2720).** `Reporter.TenantStore` in `pkg/protection` reads it from the
  barrier each of the tenant's logs is written through: the node's, or the
  tenant's own for a dedicated log and for the log of a volume tenant's own
  Raft host. The shards on the shared host and the tenant's own host are read as
  one state; while only one of the two runs on the node, the log of that one is
  stated. A log that is not known is left out. No API, SDK or CLI serves the
  report yet.
