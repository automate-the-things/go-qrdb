# Backup and Restore — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-22
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

**Raft mode only.** A standalone server is composed without the backup
service: gRPC, Unix and QUIC answer `Unimplemented`; REST answers 501
(`service not implemented: backup`) on `GET /v1/backups/list` and the
`/v1/backups/{id}` routes, and does not register `POST /v1/backups` or
`POST /v1/backups/restore`.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | CLI | `scp` permission |
|---|---|---|---|---|---|---|---|
| Create | `POST /v1/backups` | `BackupCreate` | `backup.Create` | `qrdb_backup_create` | `BackupClient.CreateBackup` | `qrdb backup create` | `backup:create` |
| List | `GET /v1/backups/list` | `BackupList` | `backup.List` | `qrdb_backup_list` | `ListBackups` | `qrdb backup list` | `backup:list` |
| Get | `GET /v1/backups/{id}` | `BackupGet` | `backup.Get` | `qrdb_backup_get` | `GetBackup` | `qrdb backup get` | `backup:read` |
| Delete | `DELETE /v1/backups/{id}` | `BackupDelete` | `backup.Delete` | `qrdb_backup_delete` | `DeleteBackup` | `qrdb backup delete` | `backup:delete` |
| Restore | `POST /v1/backups/restore` | `BackupRestore` | `backup.Restore` | `qrdb_backup_restore` | `RestoreBackup` | `qrdb backup restore` | `backup:restore` |
| Verify | `POST /v1/backups/{id}/verify` | `BackupVerify` | `backup.Verify` | `qrdb_backup_verify` | `VerifyBackup` | `qrdb backup verify` | `backup:verify` |
| Export tenant | `POST /v1/backups/tenant-export` | `BackupExportTenant` | `backup.ExportTenant` | `qrdb_backup_export_tenant` | `TenantTransferClient.ExportTenant` | `qrdb backup export-tenant` | `backup:create` |
| Import tenant | `POST /v1/backups/tenant-import` | `BackupImportTenant` | `backup.ImportTenant` | `qrdb_backup_import_tenant` | `TenantTransferClient.ImportTenant` | `qrdb backup import-tenant` | `backup:restore` |
| Read export transfer | `POST /v1/backups/tenant-export/read` | `BackupExportTenantRead` | `backup.ExportTenantRead` | `qrdb_backup_export_tenant_read` | inside `ExportTenant` | inside `export-tenant` | `backup:create` |
| Begin import transfer | `POST /v1/backups/tenant-import/begin` | `BackupImportTenantBegin` | `backup.ImportTenantBegin` | `qrdb_backup_import_tenant_begin` | inside `ImportTenant` | inside `import-tenant` | `backup:restore` |
| Append import chunk | `POST /v1/backups/tenant-import/append` | `BackupImportTenantAppend` | `backup.ImportTenantAppend` | `qrdb_backup_import_tenant_append` | inside `ImportTenant` | inside `import-tenant` | `backup:restore` |
| Commit import transfer | `POST /v1/backups/tenant-import/commit` | `BackupImportTenantCommit` | `backup.ImportTenantCommit` | `qrdb_backup_import_tenant_commit` | inside `ImportTenant` | inside `import-tenant` | `backup:restore` |
| Abort import transfer | `POST /v1/backups/tenant-import/abort` | `BackupImportTenantAbort` | `backup.ImportTenantAbort` | `qrdb_backup_import_tenant_abort` | inside `ImportTenant` | inside `import-tenant` | `backup:restore` |

The first eight are present on all six transports. The SDK reaches the two
tenant operations through `Client.TenantTransfer()`. The five transfer
operations are on the five remote transports. The SDK and the CLI drive them
from inside `ExportTenant` and `ImportTenant`; the embedded transport calls
the service directly and needs none of them.

Tenant export seals every database of one tenant into a bundle encrypted
under the key `key_ref` names (a tenant bundle is never plaintext) and signed
by the exporting server's tenant bundle signing key. Tenant import verifies
the signature, refuses a signer outside the importing server's trust set and
a bundle whose content does not match what was signed, and creates the
tenant on the requested isolation rung (`prefix`, `barrier`, `volume` or
`raft`). A refused or failed import leaves nothing behind. The whole bundle
is held in memory on both sides.

### Chunked transfers

Every transport caps one message at 4 MiB, and a tenant bundle is usually
larger. A bundle larger than one 1 MiB chunk therefore moves as a
*transfer*: an in-memory session on the node that serves it.

- **Export.** `tenant-export` answers with `transfer_id` and `bundle_size`
  and no inline `bundle`. The caller reads from `offset` 0 with
  `tenant-export/read`, which returns up to 1 MiB of `data` and `eof`, and
  reads again from the next offset until `eof`. The read that reaches
  `eof` releases the transfer. A bundle of one chunk or less comes back
  inline, `bundle_size` set and no transfer opened.
- **Import.** `tenant-import/begin` takes the import request without
  `bundle` (a `bundle` there is refused) and returns `transfer_id`.
  `tenant-import/append` stages chunk `seq` of at most 1 MiB; `seq` starts
  at 0 and counts up by one. Resending the last chunk with the same bytes is
  a no-op, so a retried append is safe. `tenant-import/commit` runs the
  whole-bundle import above on the staged bytes: the signature and every
  database are verified in full before the tenant exists, so a tampered
  chunk creates nothing. `tenant-import/abort` releases a transfer of
  either kind.

A transfer belongs to the identity that began it; any other caller gets
`NOT_FOUND` for it, as for an unknown transfer. A node holds at most 8 open
transfers, drops one idle for 15 minutes and refuses a bundle over 1 GiB.
Transfers do not survive a restart and are not shared between nodes, so
every call of one transfer must reach the same node.

```json
{ "bundle_id": "…", "databases": ["orders", "users"], "transfer_id": "9c1e…", "bundle_size": 6291456 }
```

```json
{ "transfer_id": "9c1e…", "offset": 1048576 }
```

```json
{ "data": "…", "eof": false }
```

```json
{ "transfer_id": "4b07…", "seq": 0, "data": "…" }
```

`append` and `abort` answer `204 No Content` over REST. `commit` answers as
`tenant-import` does.

The MCP tools `qrdb_backup_create` (`shard_ids`) and `qrdb_backup_restore`
(`target_shards`) take the shard list as an array of whole numbers from 0 to
2^53. A value that is not an array, or an array with any other element, is
refused with an error naming the argument, and nothing is backed up or
restored. An absent, null or empty list selects all shards.

Restore is `POST /v1/backups/restore` rather than a method on the backup's own
path, because the request selects target shards and carries a decryption key —
it is an operation on the cluster, taking a backup as input.

## Schemas

`POST /v1/backups` — `BackupRequest`:

```json
{ "destination": "/backups/daily",
  "compression": "zstd",
  "encryption": "aes256",
  "key_provider_id": "software",
  "key_ref": "backup.key",
  "metadata": { "schedule": "nightly" },
  "shard_ids": [1, 2, 3] }
```

`destination` is required: a label recorded with the backup and bound into its
authenticated data; the bytes go to the server's backup sink. `compression` is
validated and recorded, not applied to shard data. `shard_ids`
empty means **all shards**. `encryption` left unset (or empty string on the
wire) defaults to `aes256` -- it is **not** plaintext by omission. In either
case (unset or explicitly `aes256`) `key_ref` is **required**; a caller that
wants plaintext must send `encryption: "none"` outright. `key_ref` is a
key-wrap provider reference (the bare NAME of a key file inside the
server's configured key directory for the built-in `"software"` provider,
never a path), never raw key bytes — see
[../key-wrapping/api.md](../key-wrapping/api.md) for the full schema this
feature adds.

Response — `BackupInfo`:

```json
{ "id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43", "timestamp": "2026-08-19T03:00:00Z",
  "size": 4823945216, "shard_count": 3, "status": "complete",
  "checksum": "9f2c…e41a", "destination": "/backups/daily",
  "compression": "zstd", "encryption": "aes256",
  "key_provider_id": "software",
  "metadata": { "schedule": "nightly" },
  "duration_ms": 184000 }
```

`checksum` is the hex-encoded SHA-256. `error_message` is present only on a
failed backup.

`status`: `pending` · `running` · `complete` · `failed` (with `error_message`).
A failed create is **recorded**, not discarded, so it appears in `list`.
`key_provider_id` is empty for a `"none"` backup.

`GET /v1/backups/list` returns `{ "backups": [BackupInfo, …], "total": n }`,
entries **sorted by timestamp descending**.

`POST /v1/backups/restore` — `RestoreRequest`:

```json
{ "backup_id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43",
  "target_shards": [1, 2],
  "validate_first": true,
  "decryption_key_ref": "backup.key" }
```

`allow_plaintext` (omitted above) is the caller's explicit opt-in to
restore a backup whose OWN stored state is plaintext
(`encryption: "none"`). Left unset (`false`), restoring such a backup is
refused with `BackupPlaintextRestoreNotAllowedError` before any shard is
touched -- never inferred from the backup's own metadata. See
[../key-wrapping/](../key-wrapping/architecture.md) for why: an attacker
who both flips a backup's stored `encryption` to `"none"` and deletes its
envelope object produces a backup that is internally consistent
plaintext, indistinguishable by stored state alone from a genuine one.

`decryption_key_ref` is optional and usually omitted: the backup's own
envelope records the key reference it was wrapped under, so restore
resolves and decrypts it with no key material supplied at all in the
common case. Supply it only to override that stored reference (the key
file moved, or restore runs on a different node) — see
[../key-wrapping/api.md](../key-wrapping/api.md).

Response — `RestoreResult`:

```json
{ "backup_id": "3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43", "shards_restored": 2,
  "duration_ms": 96000,
  "errors": [ { "shard_id": 3, "message": "…" } ] }
```

**Restore authenticates and decrypts every target shard BEFORE importing any
of them**; a tampered/missing shard, a tampered manifest, or a stored-
metadata/artifact mismatch aborts the whole restore with one typed,
top-level error and imports nothing. `errors`/`shards_restored` above
report a narrower case: an OPERATIONAL import failure after every shard
has already passed verification, named per shard.

`POST /v1/backups/{id}/verify` — `VerifyResult`:

```json
{ "valid": true, "checksum_match": true,
  "expected_checksum": "9f2c…e41a", "actual_checksum": "9f2c…e41a" }
```

`POST /v1/backups/tenant-export` — request and response (`bundle` is
base64 in JSON):

```json
{ "tenant_id": "acme", "key_provider_id": "software", "key_ref": "tenant-bundle.key" }
```

```json
{ "bundle_id": "…", "databases": ["orders", "users"], "bundle": "…", "bundle_size": 734 }
```

A bundle larger than one chunk comes back as a transfer instead; see
[Chunked transfers](#chunked-transfers).

`POST /v1/backups/tenant-import` — request and response.
`decryption_key_ref` is optional and overrides the key reference the bundle
records.

An imported tenant is created with its first admin, exactly as
`POST /v1/tenants` creates one: the request carries the same first-admin
fields (`admin_username` and exactly one of `admin_csr_pem` and
`admin_cert_pem`, with `admin_chain_pem`, `trust_anchors_pem`,
`barrier_auto_unseal` and `volume_pool` as tenant create takes them). Nothing
about the admin is read from the bundle. An import without `admin_username`
is refused with the error tenant create gives, and an import whose admin
cannot be enrolled leaves no tenant behind. The response carries the admin's
credential; there is never a private key.

The tenant stays `provisioning` while its databases are restored and turns
`active` only after every restore has committed. A failed import drops only
the databases it created and undoes the tenant create, so the same bundle
can be imported again; a node whose tenant service cannot undo a create
without retiring the tenant ID refuses the import before creating anything.

On a dedicated rung (`barrier`, `volume`, `raft`) the import needs
`barrier_auto_unseal`. A self-managed barrier is created sealed and stays
sealed until its admin initialises it, so nothing could be restored into it:
that needs a staged import (create, initialise the barrier, then restore),
which is not supported, and the import is refused up front with
`InvalidArgument`.

A database that proxies to a remote server is refused at export: the bundle
carries no connection. A database exported with a dedicated WAL is refused
at import unless the destination honours it, which needs a `raft` tenant.
A `raft` tenant has no default database (every database is its own
shard), so a bundle that carries keys in the default database is refused on
the `raft` rung with `FailedPrecondition`.

A strictly isolated tenant (the cluster floor or the tenant's own isolation
policy is `strict`, on the `barrier`, `volume` or `raft` rung) is exported
only under the tenant's own key: `key_ref` must be the tenant ID, the
reference the tenant's data-encryption keys are wrapped under. Any other key
is refused with `PermissionDenied` before any data is read, so a strict
tenant's bundle is never sealed under an operator's key. A tenant whose
isolation policy cannot be read is refused with `Unavailable`.

```json
{ "bundle": "…", "isolation": "barrier", "decryption_key_ref": "tenant-bundle.key",
  "barrier_auto_unseal": true, "admin_username": "acme-admin", "admin_csr_pem": "-----BEGIN CERTIFICATE REQUEST-----…" }
```

```json
{ "bundle_id": "…", "tenant_id": "acme", "isolation": "barrier",
  "databases": ["orders", "users"],
  "admin": { "user_id": "7", "username": "acme-admin", "cert_pem": "…", "thumbprint": "…" } }
```

The CLI writes the exported bundle to a local file and reads it back for
import. `import-tenant` takes tenant create's first-admin flags
(`--admin-username`, `--admin-csr` or `--admin-cert`, `--admin-chain`,
`--trust-anchors`, `--barrier-auto-unseal`, `--pool`, `--out`):

```sh
qrdb backup export-tenant --tenant acme --encryption-key-file tenant-bundle.key --output acme.bundle
qrdb ca csr --username acme-admin --out ./acme-admin
qrdb backup import-tenant --input acme.bundle --isolation barrier --barrier-auto-unseal \
  --admin-username acme-admin --admin-csr ./acme-admin/csr.pem
```

## Compression and encryption

`compression` accepts `none` (the default), `zstd` and `snappy`. The value is
validated and recorded in `BackupInfo`; shard data is stored uncompressed.

| Encryption | Meaning |
|---|---|
| `aes256` | AES-256-GCM, authenticated — the default when `encryption` is left unset |
| `none` | plaintext — only by explicit request; logged at WARN and, where a compliance audit logger is configured, recorded |

The checksum provides **integrity**; authenticated encryption provides
**authenticity**. Both are on by default.

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Success | 200 | `OK` |
| Empty destination / empty ID | 400 | `INVALID_ARGUMENT` |
| Unsupported compression or encryption type | 400 | `INVALID_ARGUMENT` |
| Default encryption (unset) and no key reference | 400 | `INVALID_ARGUMENT` — `BackupEncryptionRequiredError`, **fail closed** |
| Encryption explicitly requested without a key reference | 400 | `INVALID_ARGUMENT` — `BackupEncryptionKeyRequiredError`, **fail closed** |
| Unregistered `key_provider_id`, or wrong key reference, on restore | 400 | `INVALID_ARGUMENT` — `BackupDecryptionFailedError`, **fail closed** (see [../key-wrapping/api.md](../key-wrapping/api.md)) |
| Tampered shard ciphertext on restore | 400 | `INVALID_ARGUMENT` — `BackupVerificationFailedError` wrapping `BackupShardIntegrityError`, **fail closed** -- a DIFFERENT typed error from the row above; checked at a different layer (see [../key-wrapping/api.md](../key-wrapping/api.md)) |
| Plaintext backup restored without `allow_plaintext` | 400 | `INVALID_ARGUMENT` — `BackupPlaintextRestoreNotAllowedError`, **fail closed** |
| Tenant export without `key_ref` | 400 | `INVALID_ARGUMENT`, **fail closed** |
| Tenant import of a tampered bundle, or of a bundle whose signer is not in the trust set | 400 | `INVALID_ARGUMENT`, **fail closed**: nothing is created |
| Tenant transfer unknown, expired or begun by another identity | 404 | `NOT_FOUND` — `TenantTransferNotFoundError` |
| Import chunk out of sequence | 409 | `FAILED_PRECONDITION` — `TenantTransferSequenceError` |
| Import chunk over 1 MiB, or `begin` carrying a `bundle` | 400 | `INVALID_ARGUMENT` — `TenantTransferChunkError`, `TenantTransferInlineBundleError` |
| Export read past the end of the bundle | 416 | `OUT_OF_RANGE` — `TenantTransferOffsetError` |
| Transfer bundle over 1 GiB | 413 | `RESOURCE_EXHAUSTED` — `TenantTransferTooLargeError`; the transfer is released |
| 8 transfers already open on the node | 429 | `RESOURCE_EXHAUSTED` — `TenantTransferLimitError`; retry later |
| Backup not found | 404 | `NOT_FOUND` |
| Checksum mismatch under `validate_first` | 409 | `FAILED_PRECONDITION` — restore aborts before touching shards |
| Snapshot capture failed | 500 | `INTERNAL` — recorded as `status: failed` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Standalone mode | 501 on the routes it registers (see above) | `UNIMPLEMENTED` — `backup service is not configured` |

## Pagination

`ListBackups` returns every backup, newest first, and is not paginated. The set
is bounded by operator retention, which is external to this API.

## Versioning

Backup REST paths are under `/v1/`. Nothing here is deprecated.
