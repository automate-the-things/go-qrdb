Fixed:

- **The host built-in role seeder refuses a tenant that does not exist
  (#2292).** `BuiltInRoleSeeder.ReconcileBuiltInRoles` now looks the tenant up
  and refuses one never provisioned, or deleted, with a `HostRoleSeederError`
  naming it, writing no role under its namespace. A tenant whose deletion
  tombstone exists is refused, and every role write is guarded on the
  tombstone staying absent and on the tenant record the lookup found, so a
  tenant deleted, or whose create is undone, while its roles converge gets
  none; that refusal returns at once instead of after a 5 s retry window.
- **A credential call for a tenant without a dedicated barrier answers 409, not
  501 (#2081).** A `prefix` tenant keeps no credential store; the refusal is
  now `NoTenantCredentialStoreError`, classed `FAILED_PRECONDITION` on every
  transport, so the web UI's admin-view probe no longer sees a 5xx.
