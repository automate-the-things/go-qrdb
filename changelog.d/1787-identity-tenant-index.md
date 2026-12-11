Changed:

- `DeleteTenant` removes the tenant's identity claims by a per-tenant index (#1787). `Record` and `PrepareClaim` write an entry at `__sys:identity_idx/by-tenant/{tenant}/{kind}/{id}` beside each claim of a deletable tenant, `Forget` removes it, and the teardown's `IdentityReleaser.RemoveTenantClaims` lists only that tenant's entries instead of scanning every claim in the deployment. The system tenant and isolated tenants write no entry. There is no backfill: claims written before this change have no entry.
