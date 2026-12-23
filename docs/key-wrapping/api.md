# Key Wrapping — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Key wrapping has no endpoint of its own. It is a few fields on the backup
create and restore calls. The full messages are in
[backup-restore/api.md](../backup-restore/api.md).

No message carries key bytes. A caller names a key, and the server resolves the
name on its own node.

## Create

```json
{ "destination": "/backups/daily",
  "encryption": "aes256",
  "key_provider_id": "software",
  "key_ref": "backup.key" }
```

| Field | Meaning |
|---|---|
| `key_provider_id` | ID of the registered provider that wraps the backup's key. Empty means `software`. |
| `key_ref` | The provider's key reference. For `software`, the bare name of a file in the server's `--backup-key-dir`. Required unless `encryption` is `none`. |

A provider or reference that does not work is refused before any shard is read.

## Restore

```json
{ "backup_id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43",
  "decryption_key_ref": "backup-copy.key" }
```

| Field | Meaning |
|---|---|
| `decryption_key_ref` | Used instead of the key reference stored in the backup. Leave it empty to use the stored one. |
| `allow_plaintext` | Must be `true` to restore a plaintext backup. Default `false`. |

A request cannot choose the provider. Restore uses the one that made the
backup.

## Backup information

Create, get and list return `key_provider_id`. It is empty for a `none` backup,
and REST then leaves it out. The key reference and the wrapped key are not
returned.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Go SDK | Permission |
|---|---|---|---|---|---|---|
| Create | `POST /v1/backups` | `BackupCreate` | `backup.Create` | `qrdb_backup_create` | `BackupClient.CreateBackup` | `backup:create` |
| Restore | `POST /v1/backups/restore` | `BackupRestore` | `backup.Restore` | `qrdb_backup_restore` | `BackupClient.RestoreBackup` | `backup:restore` |

All transports use the field names above. The Go SDK, remote and embedded, uses
`KeyProviderID` and `KeyRef` on `BackupRequest`, and `DecryptionKeyRef` and
`AllowPlaintext` on `RestoreRequest`. MCP returns the provider as
`KeyProviderID`.

The other backup calls are in the
[backup-restore matrix](../backup-restore/api.md#capability-matrix).

## Status and error mapping

QUIC uses the status of the same name as gRPC.

| Condition | REST | gRPC / Unix | Error |
|---|---|---|---|
| No key reference, encryption left at its default | 400 | `INVALID_ARGUMENT` | `BackupEncryptionRequiredError` |
| No key reference, `aes256` named | 400 | `INVALID_ARGUMENT` | `BackupEncryptionKeyRequiredError` |
| Unregistered provider, unusable key reference, or wrong key | 400 | `INVALID_ARGUMENT` | `BackupDecryptionFailedError` |
| Tampered or missing target shard | 400 | `INVALID_ARGUMENT` | `BackupVerificationFailedError` |
| Tampered shard, with `validate_first` | 409 | `FAILED_PRECONDITION` | `BackupChecksumMismatchError` |
| Tampered manifest | 400 | `INVALID_ARGUMENT` | `BackupManifestInvalidError` |
| Unknown envelope version | 400 | `INVALID_ARGUMENT` | `BackupEnvelopeVersionError` |
| Unknown manifest algorithm | 400 | `INVALID_ARGUMENT` | `BackupManifestAlgorithmError` |
| Metadata and envelope disagree | 400 | `INVALID_ARGUMENT` | `BackupMetadataMismatchError` |
| Plaintext backup without `allow_plaintext` | 400 | `INVALID_ARGUMENT` | `BackupPlaintextRestoreNotAllowedError` |
| `software` needed, no key directory on the server | 501 | `UNIMPLEMENTED` | `BackupKeyDirNotConfiguredError` |

The rest of the table is in
[backup-restore/api.md](../backup-restore/api.md#status-and-error-mapping).
