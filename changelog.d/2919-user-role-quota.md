Fixed:

- **The tenant user and role limits are enforced (#2919).** `max_users` and `max_roles` were stored but never held. A create past the limit is now refused with the quota error (HTTP 429) and writes nothing, on every path that creates an account (user create, invitation, registration, onboarding); two concurrent creates cannot both take the last slot, and a delete frees it. Users and custom roles a tenant already has count. Built-in roles take no slot and are never refused, and neither is the bootstrap admin. No limit is set by default.
