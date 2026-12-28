Added:

- **A layer above can watch the keys under a prefix of one tenant's own store
  (#3565).** The store an `sdk.TenantStoreResolver` returns satisfies the new
  optional interface `sdk.WatchableKVStore`: `WatchPrefix` delivers puts and
  deletes in commit order, live or from a revision, on every member that
  resolves the store, and never another tenant's. A sealed tenant is refused
  when the watch opens, and sealing it ends an open watch with
  `sdk.ErrTenantStoreSealed`. The capability is in process only; no wire call
  is added.
