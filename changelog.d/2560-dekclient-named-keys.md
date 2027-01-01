Added:

- feat(dek): the Go SDK's `DEKClient` manages a tenant's named
  data-encryption keys on every transport: `TenantDEKCreateKey`,
  `TenantDEKListKeys`, `TenantDEKDisableKey` and `TenantDEKDestroyKey`. The
  REST, gRPC, Unix socket, QUIC and MCP transports now send `KeyName` on
  status, rotate, encrypt and decrypt; before, only the embedded transport
  honoured it. A type that implements `DEKClient` must add the four methods
  (#2560).
