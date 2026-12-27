Fixed:

- **Every path that creates a tenant refuses an ID that cannot be a SPIFFE
  trust domain (#3293).** Only onboarding checked it: `CreateTenant` on the
  tenant service accepted an upper-case letter, or the cluster's own trust
  domain, and made a tenant no client certificate could ever name. Both are now
  refused with `*tenant.TenantTrustDomainError` before anything is stored.
  Stored tenants are not changed.
