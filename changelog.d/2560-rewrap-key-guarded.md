Added:

- feat(dek): replace the wrapped form of a tenant data-encryption key version, for the default keyring or a named key, so a wrapping key can be withdrawn while every existing ciphertext still decrypts. The record is written once and only if it has not changed since it was read; a lost race is `Aborted` / 409 and writes nothing. Available as `dek.KeyRewrapper`, gRPC `TenantDEKRewrapKey`, `POST /v1/dek/rewrap-key`, QUIC `dek.RewrapKey`, MCP `qrdb_dek_rewrap_key` and the embedded transport, under the new Admin-only permission `dek:rewrap-key` (#2560).

Changed:

- fix(dek): the text of a key-wrap failure (`dek.KeyWrapFailedError`) no longer includes the key-wrap provider's own error text, which could quote key material. The cause is still reachable through `errors.Is` and `errors.As` (#2560).
