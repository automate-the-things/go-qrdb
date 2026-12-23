Added:

- **`sdk.OpenTenantDAO` opens a DAO in one tenant's own store (#2732).** The
  store is resolved on every open, so a sealed or unreachable tenant is refused
  with `sdk.ErrTenantStoreSealed` and never answered from another store. The
  entity type's indexes are registered once per process, tenant and entity
  type, and again after the tenant's isolation changes.
