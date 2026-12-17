Changed:

- **The system tenant has no lift into another tenant's users or roles (#2113).** A system-tenant caller, which an auth-off request runs as, creates, reads and lists users and roles in its own tenant only: a request naming no tenant, or `system`, lands there, and a request naming any other tenant, `default` included, is refused with `CrossTenantDeniedError` (403).
