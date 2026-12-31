Added:

- **Go package `pkg/protection` reports which barrier guards a tenant's store
  (#2720).** `Reporter.TenantStore` names the barrier (the tenant's own or the
  node's), its sealing strategy, the key reference its owner signed and who can
  release its key, for a sealed barrier too. No API, SDK or CLI serves the
  report yet.
