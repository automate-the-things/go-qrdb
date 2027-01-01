Added:

- **A sealed tenant is named as the reason of a refusal (#3735).** The refusal of an operation because the caller's tenant is sealed carries the reason `TENANT_SEALED` beside its unchanged status, on REST, gRPC, QUIC, MCP and the Unix socket, so a client can tell it from a node that drains. Only a caller whose client certificate names that tenant gets it. In the Go SDK `transport.IsTenantSealed` reports it, and an error of `Client.KVStore()` over a remote transport matches `sdk.ErrTenantStoreSealed`.
