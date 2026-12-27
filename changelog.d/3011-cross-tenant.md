Added:

- **A policy can admit a service principal of another tenant (#3011).** An ABAC `allow` that names `spiffe://<tenant>/svc/<name>` under `subjects.services` lets that service do in the policy's tenant what the rule allows, while its record is active. The audit record of its calls names the tenant it acted in as `target_tenant`.

Changed:

- **Nothing else admits a service principal to another tenant (#3011).** A service principal acting in a tenant that is not its own no longer matches an `allow` that selects it by `any`, `authenticated`, `match`, role or group, and it is refused the calls that always work on the caller's own tenant, such as the audit query.
