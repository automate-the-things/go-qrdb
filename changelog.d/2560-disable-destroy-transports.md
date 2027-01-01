Added:

- feat(dek): a tenant's named data-encryption keys can be disabled and destroyed over REST (`POST /v1/dek/keys/disable`, `POST /v1/dek/keys/destroy`), gRPC and the Unix socket (`TenantDEKDisableKey`, `TenantDEKDestroyKey`), QUIC, MCP and the embedded transport. Both are one-way and need the new Admin-only permissions `dek:disable` and `dek:destroy` (#2560).
