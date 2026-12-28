Added:

- A tenant create can be held (#2708). `tenant.WithCreateSuspended` ends the create `suspended` instead of `active` once the first admin is bound, in the same single commit, so the tenant is never active in between; an operator activates it later. A held create that names no first admin is refused with `*tenant.CreateSuspendedNeedsFirstAdminError` before anything is written, and `tenant.CreateSuspendedOf` reads the option for a tenant service implemented outside `pkg/tenant`.
