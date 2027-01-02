Added:

- **The protection report names a tenant's credential store (#2720).**
  `pkg/protection`'s `Reporter.TenantStore` states the credential backend, its
  provider and its custody class from the tenant's own credential store, never
  from the node's. While the tenant's barrier is sealed the report says
  `sealed` in place of the backend and states no provider and no custody. A
  tenant without a barrier of its own has no credential store, and its report
  states none.
