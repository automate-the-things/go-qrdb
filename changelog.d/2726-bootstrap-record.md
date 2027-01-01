Security:

- **A node checks a tenant's bootstrap record at every unseal (#2726).** Each
  node keeps, beside a tenant's sealed key, a record that names that key and is
  authenticated under it. When the record or the sealed key was altered, or the
  record came from another node, the tenant stays sealed on that node and the
  unseal answers 503 (`UNAVAILABLE` on gRPC). A tenant initialized by an earlier
  build gets its record at its first unseal.
