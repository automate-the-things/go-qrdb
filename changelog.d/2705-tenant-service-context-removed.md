Removed:

- **BREAKING: `Node.TenantServiceContext` is gone (#2705).** With it go `node.TenantServiceContextError`, `node.ErrTenantServiceContextExpired`, `node.ErrTenantServiceContextStrictTenant`, `node.CeremonyOperationRefusedError`, `node.ErrCeremonyOperationRefused` and `embedded.CeremonyAuthMiddlewareAbsentError`. The embedded `LoginClient` reads the account before the login itself, so a host needs no identity inside the tenant for it. A host that acts inside a tenant does so under a delegation the tenant issues (`Node.DelegatedContext`).
