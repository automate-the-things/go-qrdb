Fixed:

- A tenant create with a placement policy is no longer sent to a server that would drop the policy: every network transport of the Go SDK, and the CLI through it, checks that the server's capability report lists `serving-set-placement` and otherwise refuses with `CapabilityUnsupportedError`. The caller needs `admin:capabilities` for that check.
- A tenant's placement policy is recorded before anything is placed for the tenant, and the record is taken back when the create is undone. Tenants of every isolation type can have one.
- Deleting a tenant, or undoing its create, also removes its first admin's pin and its placement policy record, so an undone tenant's id can be created again with another first admin. A record that cannot be removed fails the delete, which is issued again to finish it.
- A tenant's own CA can sign its placement policy from the second epoch on.
- A node refuses to record a placement policy while its build does not enforce placement policies, and a policy must admit enough nodes by its selector, spread keys and admission, not only by its named set.
- Setting a policy again answers with the record that is stored, and a retry of a recorded policy succeeds when the cluster's membership has changed or cannot be read.
- A corrupt placement policy record is reported as an internal error, not as a refusal of the caller.
- `qrdb_tenant_create` over MCP refuses a string argument, the placement policy included, that is sent as another JSON type.
- The MCP and QUIC transports of the Go SDK keep the server's status, reason and retry delay on a refused placement policy call.
- `qrdb tenant placement prepare` runs without a server.
