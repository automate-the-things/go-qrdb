Added:

- **`sdk.OpenTenantDAO` opens a DAO in one tenant's own store (#2732).** The
  store is resolved on every open, so a sealed or unreachable tenant is refused
  with `sdk.ErrTenantStoreSealed` and never answered from another store. The
  entity type's indexes are registered once in that store, and an open that
  declares one of them otherwise is refused. The records are kept
  apart from the tenant's databases, count as tenant data when its isolation
  is changed, and are out of reach of an earlier or a later tenant of the same
  id: a DAO kept past its tenant's removal is refused. A store that is not an `sdk.AtomicKVStore` is refused with
  `sdk.ErrKVAtomicWriteUnsupported`.
