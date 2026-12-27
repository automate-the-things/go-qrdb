# Key Wrapping — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Key wrapping adds no new RPC surface of its own. It changes the request and
response shapes of `POST /v1/backups` and `POST /v1/backups/restore`
(and their gRPC/QUIC/MCP/embedded equivalents), documented in full in
[backup-restore/api.md](../backup-restore/api.md). This document covers only
the fields this feature adds or changes to that existing schema.

## `POST /v1/backups` — `BackupRequest`, new fields

```json
{ "destination": "s3://acme-backups/qrdb",
  "compression": "zstd",
  "encryption": "aes256",
  "key_provider_id": "software",
  "key_ref": "backup.key",
  "metadata": { "schedule": "nightly" },
  "shard_ids": [1, 2, 3] }
```

| Field | Type | Meaning |
|---|---|---|
| `key_provider_id` | string | the registered `keywrap.Provider` ID to wrap this backup's DEK with. Empty defaults to `"software"` when `key_ref` is set. |
| `key_ref` | string | the key reference the named provider resolves — for `"software"`, the bare NAME of a key file inside the server's configured key directory (`--backup-key-dir`), never a path. |

**There is no inline key field** (see
[architecture.md](architecture.md#no-inline-key)): raw key bytes never
cross the wire on this message. `key_ref` is required when `encryption` is `"aes256"` (or
defaulted to it). A `key_provider_id` that is not registered is refused
before any shard is captured.

## Response — `BackupInfo`, new field

```json
{ "id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43", "timestamp": "2026-10-04T03:00:00Z",
  "size": 4823945216, "shard_count": 3, "status": "complete",
  "checksum": "9f2c…e41a", "destination": "s3://acme-backups/qrdb",
  "compression": "zstd", "encryption": "aes256",
  "key_provider_id": "software",
  "metadata": { "schedule": "nightly" },
  "duration_ms": 184000 }
```

`key_provider_id` is empty for a `"none"` backup. Nothing about the wrapped
DEK, the envelope's nonce, or the format version is surfaced here — see
[architecture.md](architecture.md#backup-integration) for why.

## `POST /v1/backups/restore` — `RestoreRequest`, new fields

```json
{ "backup_id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43",
  "target_shards": [1, 2],
  "validate_first": true,
  "decryption_key_ref": "backup.key",
  "allow_plaintext": false }
```

| Field | Type | Meaning |
|---|---|---|
| `decryption_key_ref` | string | overrides the key reference stored in the backup's own envelope (e.g. the key file moved, or restore runs on a different node). Left empty, the stored reference is used — restore needs no key material supplied at all in the common case. Mirrors `key_ref` on create. |
| `allow_plaintext` | bool | explicit opt-in to restore a backup whose stored state is plaintext. Default `false`: a plaintext backup is refused with `*BackupPlaintextRestoreNotAllowedError` before any shard is touched. Never inferred from the backup's metadata. |

There is no inline `decryption_key` field either — see
[architecture.md](architecture.md#no-inline-key).

The provider actually used to `Unwrap` is whichever `key_provider_id` the
backup itself was created under — a restore request does not choose a
different provider than the one that wrapped the DEK; `decryption_key_ref`
only supplies that provider's own reference (a bare file NAME inside the
server's configured key directory, for `"software"`).

## Capability matrix

Key wrapping adds fields to two existing messages, not new verbs. Every
transport carries the fields above on these two capabilities:

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Create | `POST /v1/backups` | `BackupCreate` | `backup.Create` | `qrdb_backup_create` | `BackupClient.CreateBackup` | `backup:create` |
| Restore | `POST /v1/backups/restore` | `BackupRestore` | `backup.Restore` | `qrdb_backup_restore` | `RestoreBackup` | `backup:restore` |

The other backup capabilities are in the
[backup-restore matrix](../backup-restore/api.md#capability-matrix).

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| `key_provider_id` names an unregistered provider (create or restore) | 400 | `INVALID_ARGUMENT` — `*BackupDecryptionFailedError` |
| Wrong key file on restore (an explicit `decryption_key_ref` override, or the stored reference, that does not match) | 400 | `INVALID_ARGUMENT` — `*BackupDecryptionFailedError` |
| A `key_ref` the software provider cannot use (not a bare file name, missing file, wrong size) | 400 | `INVALID_ARGUMENT` — `*BackupDecryptionFailedError`, with no detail about the cause |
| Encrypted create with no `key_ref` | 400 | `INVALID_ARGUMENT` — `*BackupEncryptionKeyRequiredError` |
| Create with `encryption` unset and no key | 400 | `INVALID_ARGUMENT` — `*BackupEncryptionRequiredError` |
| Restore of a plaintext-stored backup without `allow_plaintext` | 400 | `INVALID_ARGUMENT` — `*BackupPlaintextRestoreNotAllowedError` |
| Tampered shard ciphertext on restore — aborts the WHOLE restore, before any shard is imported | 400 | `INVALID_ARGUMENT` — `*BackupVerificationFailedError` (wrapping `*BackupShardIntegrityError`) |
| Tampered manifest on restore (the sealed header, not a shard) — aborts before any shard is touched | 400 | `INVALID_ARGUMENT` — `*BackupManifestInvalidError`, returned directly (not wrapped in `*BackupVerificationFailedError`: the manifest is authenticated once, up front, before PASS 1's per-shard verification loop even starts) |
| Stored metadata and the artifact disagree about encryption (a downgrade attempt) | 400 | `INVALID_ARGUMENT` — `*BackupMetadataMismatchError` |
| The envelope names an unsupported format version or manifest algorithm | 400 | `INVALID_ARGUMENT` — `*BackupEnvelopeVersionError` / `*BackupManifestAlgorithmError` |
| The built-in `"software"` key-wrap provider is resolved with no key directory configured (`--backup-key-dir` / `server.WithKeyDir` / `lifecycle.Infra.KeyDir`) — a server-side capability gap, never a caller-supplied-value problem | 501 | `UNIMPLEMENTED` — `*BackupKeyDirNotConfiguredError` |

These join, not replace, the existing mapping table in
[backup-restore/api.md](../backup-restore/api.md#status-and-error-mapping).
