Added:

- **Identity provider mappings have a store (#2404).** `pkg/idpmap` stores, per tenant, which role a claim of an identity provider gives: provider, claim name, claim value (exact or prefix) and role ID. A create is refused when the role is not a live role of the tenant, and deleting a role deletes its mappings. Security Officer, Admin, tenant agent and Owner can be mapped by exact value only. No transport serves the mappings yet.
