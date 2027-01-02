# Tenant DEK Keyring — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column. QUIC frames carry
the same protobuf messages.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Go SDK (`Client.DEK()`) | Permission |
|---|---|---|---|---|---|---|
| Status | `GET /v1/dek/status` | `TenantDEKStatus` | `dek.Status` | `qrdb_dek_status` | `TenantDEKStatus` | `dek:status` |
| Rotate | `POST /v1/dek/rotate` | `TenantDEKRotate` | `dek.Rotate` | `qrdb_dek_rotate` | `TenantDEKRotate` | `dek:rotate` |
| Retire | `POST /v1/dek/retire` | `TenantDEKRetire` | `dek.Retire` | `qrdb_dek_retire` | `TenantDEKRetire` | `dek:retire` |
| Encrypt | `POST /v1/dek/encrypt` | `TenantDEKEncrypt` | `dek.Encrypt` | `qrdb_dek_encrypt` | `TenantDEKEncrypt` | `dek:encrypt` |
| Decrypt | `POST /v1/dek/decrypt` | `TenantDEKDecrypt` | `dek.Decrypt` | `qrdb_dek_decrypt` | `TenantDEKDecrypt` | `dek:decrypt` |
| Rewrap | `POST /v1/dek/rewrap` | `TenantDEKRewrap` | `dek.Rewrap` | `qrdb_dek_rewrap` | `TenantDEKRewrap` | `dek:rewrap` |
| Create named key | `POST /v1/dek/keys/create` | `TenantDEKCreateKey` | `dek.CreateKey` | `qrdb_dek_create_key` | `TenantDEKCreateKey` | `dek:create` |
| List named keys | `GET /v1/dek/keys` | `TenantDEKListKeys` | `dek.ListKeys` | `qrdb_dek_list_keys` | `TenantDEKListKeys` | `dek:list` |
| Disable named key | `POST /v1/dek/keys/disable` | `TenantDEKDisableKey` | `dek.DisableKey` | `qrdb_dek_disable_key` | `TenantDEKDisableKey` | `dek:disable` |
| Destroy named key | `POST /v1/dek/keys/destroy` | `TenantDEKDestroyKey` | `dek.DestroyKey` | `qrdb_dek_destroy_key` | `TenantDEKDestroyKey` | `dek:destroy` |
| Replace a wrapped key | `POST /v1/dek/rewrap-key` | `TenantDEKRewrapKey` | `dek.RewrapKey` | `qrdb_dek_rewrap_key` | — (embedded `Transport.TenantDEKRewrapKey`) | `dek:rewrap-key` |

The server serves every capability on every transport, and every handler routes
through the same `service.DEKServicer`, so tenant scoping and behaviour cannot
diverge. All of them are on `DEKClient`, so on all six SDK transports, except
Replace a wrapped key: in the Go SDK only the embedded transport has it, and the
remote ones do not have it yet.

The TypeScript SDK's `dek` client has `status`, `rotate`, `retire` and
`rewrap`, over REST and over the desktop's `TenantBinding` (`DEKStatus`,
`DEKRotate`, `DEKRetire`, `DEKRewrap`).

`dek:create`, `dek:disable`, `dek:destroy` and `dek:rewrap-key` are held by
Admin only, like `dek:rotate`. `dek:list` is held by Admin and Operator, like `dek:status`.
None of them uses a key, so none is a duty of the Security Officer role.

## Tenant

Every request carries an optional `tenant_id` (REST status takes it as a query
parameter). It may only name the caller's own tenant; empty means the caller's
tenant. Anything else is 403 / `PermissionDenied`, from the system tenant too.
In process, bind the tenant with `sdk.ContextWithTenant`; an unbound context
acts on the system tenant.

## Key name

Status, Rotate, Encrypt and Decrypt carry an optional `key_name` (REST status
takes it as a query parameter, `GET /v1/dek/status?key_name=payments`; MCP
takes it as an optional argument). Empty means the tenant's default keyring,
exactly as before. Any other name acts on that named key of the caller's
tenant, created with Create named key. Permissions do not change with the
name. A named key's ciphertext does not decrypt under the default keyring or
another name, and the reverse (400 / `INVALID_ARGUMENT`). Retire and Rewrap act
on the default keyring only. Replace a wrapped key takes the same optional
`key_name`.

The Go SDK request types carry `KeyName`, and every SDK transport passes it.

## Schemas

Byte fields are base64 (RFC 4648) in JSON and raw `bytes` in protobuf.

Encrypt:

```json
// request
{"tenant_id": "acme", "plaintext": "czNjcmV0", "aad": "YWNtZS9kYi9wYXNzd29yZC92Mw=="}
// response
{"ciphertext": "UURFSwEAAAAAAAAAAg...", "version": 2}
```

Decrypt:

```json
// request
{"ciphertext": "UURFSwEAAAAAAAAAAg...", "aad": "YWNtZS9kYi9wYXNzd29yZC92Mw=="}
// response
{"plaintext": "czNjcmV0", "version": 2}
```

Rewrap:

```json
// request
{"ciphertext": "UURFSwEAAAAAAAAAAQ...", "aad": "..."}
// response — from == to when the input was already current (returned unchanged)
{"ciphertext": "UURFSwEAAAAAAAAAAg...", "from_version": 1, "to_version": 2}
```

Rotate (`{"tenant_id": ""}`), Retire (`{"version": 1}`) and Status all answer
the status shape. For a named key it also carries `key_name`, and
`disabled_at` / `destroyed_at` once the key is disabled or destroyed. The
default keyring's status never carries those three fields:

```json
{"tenant_id": "acme", "algorithm": "AES-256-GCM", "current_version": 2,
 "versions": [
   {"version": 1, "created_at": "2026-10-01T12:00:00Z", "retired_at": "2026-10-01T13:00:00Z"},
   {"version": 2, "created_at": "2026-10-01T12:30:00Z", "provider_id": "software", "key_ref": "acme"}]}
```

Create named key (`key_name` is 1 to 128 bytes of `[A-Za-z0-9._-]`, starting
with a letter or digit) answers the key shape; List named keys
(`GET /v1/dek/keys?tenant_id=acme`) answers the keys sorted by name. The
tenant's default keyring is not a named key and is never listed; a tenant
with no named key gets `{"keys": []}`.

```json
// create request
{"tenant_id": "acme", "key_name": "payments"}
// create response, and each entry of the list response's "keys"
{"tenant_id": "acme", "name": "payments", "algorithm": "AES-256-GCM",
 "current_version": 1, "created_at": "2026-12-22T12:00:00Z",
 "provider_id": "software", "key_ref": "acme"}
```

`disabled_at` and `destroyed_at` appear once the key is disabled or
destroyed. In protobuf the messages are `TenantDEKKey` and
`TenantDEKListKeysResponse`, with times as `*_at_unix` seconds (0 when
unset). Neither message has a field that can carry a key.

Disable named key and Destroy named key take the same request as Create named
key and answer the status shape. Neither can be undone:

- **Disable** sets `disabled_at`. Encrypt, decrypt and rotate under the name
  are refused from then on (409 / `FAILED_PRECONDITION`). Disabling a disabled
  key succeeds and keeps the first time; a destroyed key is refused.
- **Destroy** works on an enabled or a disabled key. It removes every
  version's wrapped key, provider ID and key reference from the key's record
  and sets `destroyed_at`. Data sealed under the key cannot be decrypted
  again. The same step removes every earlier revision of the key's record, so
  the store holds the wrapped keys at no revision. Snapshots and backups taken
  before the destroy still hold them. The name stays taken: status and list
  still show the key, and creating it again is refused (409 /
  `ALREADY_EXISTS`). Destroying a destroyed key succeeds, keeps the first time
  and removes the earlier revisions again: repeat a destroy that failed.

```json
// disable or destroy request
{"tenant_id": "acme", "key_name": "payments"}
// destroy response
{"tenant_id": "acme", "algorithm": "AES-256-GCM", "current_version": 1,
 "versions": [{"version": 1, "created_at": "2026-12-22T12:00:00Z"}],
 "key_name": "payments", "disabled_at": "2026-12-23T09:00:00Z",
 "destroyed_at": "2026-12-23T09:05:00Z"}
```

Replace a wrapped key unwraps one version's key and wraps the same key again
under the key-wrap provider and key reference the node is configured with now,
then answers the status shape. An empty `key_name` is the default keyring;
`version` is required, and the MCP tool refuses one that is not a positive whole
number below 2^53. It differs from Rewrap, which re-encrypts a caller's
ciphertext: here no ciphertext changes, and data sealed under the version still
decrypts. The key itself is never returned.

```json
// request
{"tenant_id": "acme", "key_name": "payments", "version": 1}
// response
{"tenant_id": "acme", "algorithm": "AES-256-GCM", "current_version": 1,
 "versions": [{"version": 1, "created_at": "2026-12-22T12:00:00Z",
               "provider_id": "software", "key_ref": "acme-2027"}],
 "key_name": "payments"}
```

The record is written once, and only if it has not changed since it was read.
If it has, nothing is written and the call is refused (409 / `ABORTED`): read
the status again and repeat the call if it is still needed. A disabled key can
be rewrapped; a destroyed key or a retired version is refused (409 /
`FAILED_PRECONDITION`).

`current_version` 0 with an empty `versions` list means the tenant has no
keyring yet. In protobuf, times are `created_at_unix` / `retired_at_unix`
seconds, and the status response's `disabled_at_unix` / `destroyed_at_unix`
are 0 when unset; `retired_at_unix` is 0 for a live version. `provider_id` and
`key_ref` name the key-wrap KEK that wrapped each version's key, for
audit — never the key itself; both are empty for a retired version (its
wrapped key, provider ID and key reference are destroyed on retirement).
See [key-wrapping](../key-wrapping/architecture.md).

## Errors

| Condition | REST | gRPC / QUIC / MCP |
|---|---|---|
| Missing or malformed argument | 400 | `INVALID_ARGUMENT`; on MCP a missing or non-base64 `plaintext` or `ciphertext`, or a non-base64 `aad`, is a tool error with text and no code |
| Another tenant named | 403 | `PERMISSION_DENIED` |
| Not a keyring ciphertext | 400 | `INVALID_ARGUMENT` |
| Ciphertext does not authenticate (tampered, different AAD, other tenant) | 400 | `INVALID_ARGUMENT` |
| Version never existed | 404 | `NOT_FOUND` |
| Version retired | 409 | `FAILED_PRECONDITION` |
| Retire the current version | 409 | `FAILED_PRECONDITION` |
| Tenant sealed or keyring store unavailable | 503 | `UNAVAILABLE` |
| Stored keyring corrupt | 500 | `DATA_LOSS` |
| Lost to concurrent updates, or the record changed during Replace a wrapped key | 409 | `ABORTED` |
| Stored keyring holds an unwrapped key per version (refused, never migrated) | 500 | `DATA_LOSS` |
| No key directory configured for the built-in "software" key-wrap provider | 501 | `UNIMPLEMENTED` |
| An unregistered key-wrap provider ID, a bad key reference, or a KEK authentication failure | 400 | `INVALID_ARGUMENT` |
| Named key does not exist | 404 | `NOT_FOUND` |
| Named key already exists (create) | 409 | `ALREADY_EXISTS` |
| Named key disabled or destroyed | 409 | `FAILED_PRECONDITION` |
| Destroy while a member of the cluster runs a release that cannot remove the key's earlier revisions; nothing is cleared | 503 | `UNAVAILABLE` |
| Destroy over a store that cannot remove them; nothing is cleared | 501 | `UNIMPLEMENTED` |
| Invalid key name | 400 | `INVALID_ARGUMENT` |
| The node's DEK provider has no named keys, or cannot replace a wrapped key | 501 | `UNIMPLEMENTED` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Service not configured | 404 (route absent) | `UNIMPLEMENTED`; on MCP the tools are absent |
