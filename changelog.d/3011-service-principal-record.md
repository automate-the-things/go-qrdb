Added:

- **Service principal records (#3011).** A service has a record of kind `svc` in a tenant: a name, a state and a generated identifier. Create, read, list, disable and delete are on REST, gRPC, QUIC, MCP and the Unix socket and in `sdk/go` (`Client.ServicePrincipals`), each under its own `service_principals:*` permission, in the caller's own tenant only, and each audited with the caller; a node without an audit logger refuses them.
