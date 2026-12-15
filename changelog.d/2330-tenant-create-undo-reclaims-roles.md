Fixed:

- **An undone tenant create leaves no seeded role behind (#2330).** A create
  whose platform init statement cannot be claimed is now undone through the
  fenced teardown `UndoCreateTenant` runs: the tombstone commits first, then
  the barrier, keyspace and identity claims are reclaimed, so a role the host
  seeder committed meanwhile does not survive; the id is free for a retry once
  every node acknowledged the cleanup (retired while the tenant-undo feature is
  not active). The host seeder guards its writes on the exact record bytes its
  lookup checked (new `TenantService.GetTenantRecord`), so a record replaced by
  a reuse of the id between lookup and write is refused, and a store read
  failure after a refused write returns at once.
