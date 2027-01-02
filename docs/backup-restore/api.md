# Backup and Restore — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC methods.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | Permission |
|---|---|---|---|---|---|---|
| Create | `POST /v1/backups` | `BackupCreate` | `backup.Create` | `qrdb_backup_create` | `CreateBackup` | `backup:create` |
| List | `GET /v1/backups/list` | `BackupList` | `backup.List` | `qrdb_backup_list` | `ListBackups` | `backup:list` |
| Get | `GET /v1/backups/{id}` | `BackupGet` | `backup.Get` | `qrdb_backup_get` | `GetBackup` | `backup:read` |
| Delete | `DELETE /v1/backups/{id}` | `BackupDelete` | `backup.Delete` | `qrdb_backup_delete` | `DeleteBackup` | `backup:delete` |
| Restore | `POST /v1/backups/restore` | `BackupRestore` | `backup.Restore` | `qrdb_backup_restore` | `RestoreBackup` | `backup:restore` |
| Verify | `POST /v1/backups/{id}/verify` | `BackupVerify` | `backup.Verify` | `qrdb_backup_verify` | `VerifyBackup` | `backup:verify` |

The MCP create tool has no `metadata` argument. MCP results are JSON with the
Go field names, and durations as integer `ns` counts.

The MCP tools `qrdb_backup_create` (`shard_ids`) and `qrdb_backup_restore`
(`target_shards`) take the shard list as an array of whole numbers from 0 to
2^53. A value that is not an array, or an array with any other element, is
refused with an error naming the argument, and nothing is backed up or
restored. An absent, null or empty list selects the same shards as an empty
`shard_ids` or `target_shards` in the requests below.

A REST backup request is cancelled after 60 seconds, and over HTTP/1.1 and
HTTP/2 the server's 30-second write timeout means one that runs longer than 30
seconds gets no answer. Use another transport for a backup or restore that
takes longer.

## Raft mode only

A standalone server has no backup service:

| Transport | Answer |
|---|---|
| gRPC / Unix | `UNIMPLEMENTED`, `backup service is not configured` |
| REST | 501, `service not implemented: backup`, on `GET /v1/backups/list` and the `/v1/backups/{id}` routes; `POST /v1/backups` and `POST /v1/backups/restore` are not registered |
| QUIC | the `backup.*` methods are not registered |
| MCP | the `qrdb_backup_*` tools are not listed |
| Embedded | `NilServiceError` |

## Create

`BackupRequest`:

```json
{ "destination": "/backups/daily",
  "compression": "zstd",
  "encryption": "aes256",
  "key_provider_id": "software",
  "key_ref": "backup.key",
  "metadata": { "schedule": "nightly" },
  "shard_ids": [1, 1000] }
```

- `destination` is required. It is a label recorded with the backup and bound
  into its authenticated data; the bytes go to the server's backup sink.
- `compression` is `none` (default), `zstd` or `snappy`. It is validated and
  recorded; shard data is stored uncompressed.
- `encryption` is `aes256` (AES-256-GCM, the default when unset) or `none`.
  Plaintext happens only by asking for `none`; it is logged at WARN and audited
  where an audit logger is configured.
- `key_ref` is required unless `encryption` is `none`. It is a reference the
  key-wrap provider resolves, never key bytes: for the built-in `software`
  provider, the bare name of a file in the server's key directory. See
  [../key-wrapping/api.md](../key-wrapping/api.md).
- `shard_ids` empty means every shard loaded on the serving node except those of
  tenants under strict isolation
  ([engineering.md](engineering.md#strict-tenants)). On a multi-node cluster
  that is not every shard of the cluster.

Create is synchronous: it answers when the backup is complete or has failed.

`BackupInfo`:

```json
{ "id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43", "timestamp": "2026-08-19T03:00:00Z",
  "size": 4823945216, "shard_count": 2, "status": "complete",
  "checksum": "9f2c…e41a", "destination": "/backups/daily",
  "compression": "zstd", "encryption": "aes256",
  "key_provider_id": "software",
  "metadata": { "schedule": "nightly" },
  "duration_ms": 184000 }
```

`checksum` is the hex SHA-256 of the stored shard bytes. `status` is `running`,
`complete` or `failed`; a failed backup carries `error_message`.
`key_provider_id` is empty for a plaintext backup.

## List, get, delete

`GET /v1/backups/list` returns `{ "backups": [BackupInfo, …], "total": n }`,
newest first, not paginated.

With a sink (`--backup-dir` or `backup.destination`), `list` shows what the sink
holds. A create that failed is not in it: the create call returns the error, and
`get` finds the failed record only on the node that ran it, until it restarts.
Without a sink, failed creates are listed.

Delete answers 204 on REST with no body, and `{"deleted": true}` on MCP.

## Restore

`RestoreRequest`:

```json
{ "backup_id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43",
  "target_shards": [1000],
  "validate_first": true,
  "decryption_key_ref": "backup.key",
  "allow_plaintext": false }
```

- `target_shards` empty means every shard in the backup.
- `validate_first` checks the checksum first.
- `decryption_key_ref` is usually omitted: the backup records the reference it
  was wrapped under. Supply it to override that reference.
- `allow_plaintext` is required to restore a backup stored in plaintext. It is
  never inferred from the backup's metadata; see
  [../key-wrapping/architecture.md](../key-wrapping/architecture.md#envelope-format).

`RestoreResult`:

```json
{ "backup_id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43", "shards_restored": 1,
  "duration_ms": 96000,
  "errors": [ { "shard_id": 1, "message": "…" } ] }
```

Every target shard is authenticated and decrypted before any is imported. A
failure there fails the request and imports nothing. Shards are then imported
one at a time, and **an import refusal is reported in `errors` under a success
status**, so a caller must read `errors`. A shard is refused when it is:

- shard 1, the system shard, which only `qrdbd start --restore-backup-id`
  restores;
- a shard with more than one voting replica;
- not a database's own raft shard managed by this node;
- a shard that already holds a snapshot as new as the backup's or newer: a
  restore does not undo later writes. The shard runs on with the data it had.

A refused shard is not counted in `shards_restored`.

## Verify

`VerifyResult`:

```json
{ "valid": true, "checksum_match": true,
  "expected_checksum": "9f2c…e41a", "actual_checksum": "9f2c…e41a" }
```

A mismatch is a success status with `valid: false`; `errors` says why. `valid`
is also false for a backup whose status is not `complete`.

The checksum detects corruption. Tampering is detected by the authenticated
encryption, when a restore decrypts the backup.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 201 create, 204 delete, 200 otherwise | `OK` |
| Empty destination or ID (`BackupEmptyDestinationError`, `BackupEmptyIDError`) | 400 | `INVALID_ARGUMENT` |
| Unsupported compression or encryption (`BackupInvalidCompressionError`, `BackupInvalidEncryptionError`) | 400 | `INVALID_ARGUMENT` |
| No key reference: encryption unset (`BackupEncryptionRequiredError`) or `aes256` (`BackupEncryptionKeyRequiredError`) | 400 | `INVALID_ARGUMENT` |
| Unregistered key provider, or a key reference that does not resolve or unwrap (`BackupDecryptionFailedError`) | 400 | `INVALID_ARGUMENT` |
| Tampered or missing shard on restore (`BackupVerificationFailedError`) | 400 | `INVALID_ARGUMENT` |
| Tampered manifest, unknown envelope version or algorithm (`BackupManifestInvalidError`, `BackupEnvelopeVersionError`, `BackupManifestAlgorithmError`) | 400 | `INVALID_ARGUMENT` |
| Metadata and stored backup disagree (`BackupMetadataMismatchError`) | 400 | `INVALID_ARGUMENT` |
| Plaintext backup restored without `allow_plaintext` (`BackupPlaintextRestoreNotAllowedError`) | 400 | `INVALID_ARGUMENT` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| A strict tenant's shard is named (`BackupStrictTenantError`), or a shard's owner cannot be read (`BackupShardOwnerUnresolvedError`) | 403 | `PERMISSION_DENIED` |
| Backup not found (`BackupNotFoundError`) | 404 | `NOT_FOUND` |
| Checksum mismatch under `validate_first` (`BackupChecksumMismatchError`) | 409 | `FAILED_PRECONDITION` |
| Snapshot capture failed (`BackupCreateError`), unless its cause has a status of its own | 500 | `INTERNAL` |
| Server has no key directory (`BackupKeyDirNotConfiguredError`) | 501 | `UNIMPLEMENTED` |
| Snapshot not ready in time (`ShardSnapshotTimeoutError`) | 503 | `UNAVAILABLE` |
