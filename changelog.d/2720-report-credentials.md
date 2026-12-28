Added:

- **The protection report names a tenant's credential store (#2720).**
  `pkg/protection`'s `Reporter.TenantStore` states the credential backend, its
  provider and its custody class, while the tenant's barrier is sealed too. A
  tenant without a barrier of its own has no credential store, and its report
  states none.
