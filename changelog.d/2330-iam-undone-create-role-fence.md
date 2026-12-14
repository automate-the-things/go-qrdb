Fixed:

- **An undone tenant create leaves no built-in role behind (#2330).** When a
  create's record has committed but its platform init statement cannot be
  claimed, the rollback now marks the record undone before anything else, so
  the host built-in role seeder writes nothing more and starts nothing new
  for it. It then releases the tenant's identity claims and reclaims its
  keyspace while the marked record still holds the id, and removes the record
  last. A role seeded before the rollback no longer outlives it, and a reuse
  of the id never inherits it. The seeder guards its writes on the exact
  record bytes its lookup checked (`TenantService.GetTenantRecord`), so a
  record replaced after the lookup gets no role. A failed read while it
  diagnoses a refused write now returns at once instead of after a 5 s retry
  window.
