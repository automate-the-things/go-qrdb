Changed:

- **A login into a tenant that is not active is refused (#2708).** `LoginClient.FinishLogin` of the embedded transport refuses an account whose tenant is `suspended`, `disabled` or `provisioning` with `TenantNotActiveError`, before it verifies a proof or issues a session. The system tenant is never refused, and a node without request authentication enforces no tenant status.
