Removed:

- **The index of ids across tenants (#2727).** No record under
  `__sys:identity_idx/` is written or read any more, and deleting a tenant has
  no claims to release. A create of a user, role or group in a tenant that has a
  deletion record is refused with `tenant.TenantDeletedError`. Removed from
  `pkg/tenant`: `IdentityIndex`, `NewIdentityIndex`, `NewResolvedIdentityIndex`,
  `OwningTenant`, `ReconcileDeletedIdentity`, `IdentityClaimFencer`,
  `ClaimFenceGuards`, `ClaimFenceMoved`, `Claim`, `IdentityReleaser`,
  `IdentityKind`, `IdentityID` and the index's errors. Also removed:
  `user.WithIdentityIndex` and `role.WithIdentityIndex`.
- **The migration of auth-factor records with no tenant (#2727).**
  `service.MigrateFactorsToTenants`, its report and refusal types, and the
  `LegacyStore` of the routed auth-factor service are removed. A factor record
  stored with no tenant in its key is not read; its user enrols the factor
  again.
