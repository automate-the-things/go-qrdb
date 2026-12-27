Changed:

- **An object-storage namespace claim carries no database name (#2725).** The cluster-wide claim an `objstore` database holds on its provider namespace, kept in the system store, names the database by its tenant and opaque incarnation only, so an isolated tenant's database name is not written there. `database.NamespaceClaim.Name` is removed, and `database.NamespaceClaimedError` names the holder by `HolderIncarnation` in place of `HolderName`, so a refused create no longer tells one tenant another's database name.
