Fixed:

- **The host built-in role seeder refuses a tenant that does not exist
  (#2292).** `BuiltInRoleSeeder.ReconcileBuiltInRoles` now looks the tenant up
  and refuses one never provisioned, or deleted, with a `HostRoleSeederError`
  naming it, writing no role under its namespace.
- **A credential call for a tenant without a dedicated barrier answers 409, not
  501 (#2081).** A `prefix` tenant keeps no credential store; the refusal is
  now `NoTenantCredentialStoreError`, classed `FAILED_PRECONDITION` on every
  transport, so the web UI's admin-view probe no longer sees a 5xx.
