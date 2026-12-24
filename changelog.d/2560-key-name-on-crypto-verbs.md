Added:

- feat(dek): status, rotate, encrypt and decrypt can act on a named tenant DEK.
  `DEKServicer.Status`, `Rotate`, `Encrypt` and `Decrypt` take a key name. An
  empty name acts on the tenant's default keyring, as before. Any other name
  acts on that named key and returns `*dek.UnsupportedError` (501 /
  `UNIMPLEMENTED`) when the node's DEK provider has no named keys. The gRPC
  requests `TenantDEKRequest`, `TenantDEKEncryptRequest` and
  `TenantDEKDecryptRequest` gain `key_name`. REST takes `key_name` in the body
  of `POST /v1/dek/rotate`, `/v1/dek/encrypt` and `/v1/dek/decrypt`, and as a
  query parameter on `GET /v1/dek/status`. QUIC `dek.Status`, `dek.Rotate`,
  `dek.Encrypt` and `dek.Decrypt` take it in the frame, and MCP
  `qrdb_dek_status`, `qrdb_dek_rotate`, `qrdb_dek_encrypt` and
  `qrdb_dek_decrypt` as an optional `key_name` argument. The embedded SDK
  transport passes it through. The status response gains `key_name`,
  `disabled_at` and `destroyed_at`, all omitted for the default keyring, so the
  default keyring's status JSON is unchanged. Permissions are unchanged. A
  named key's ciphertext does not decrypt under the default keyring, or the
  reverse (`INVALID_ARGUMENT`). An unknown name is `NOT_FOUND` (#2560).
