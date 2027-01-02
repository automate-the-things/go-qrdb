# Backup and Restore — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Exported surface

`sdk/go/transport`:

```go
type BackupClient interface {
	CreateBackup(ctx context.Context, req *BackupRequest) (*BackupInfo, error)
	ListBackups(ctx context.Context) ([]BackupInfo, error)
	GetBackup(ctx context.Context, id string) (*BackupInfo, error)
	DeleteBackup(ctx context.Context, id string) error
	RestoreBackup(ctx context.Context, req *RestoreRequest) (*RestoreResult, error)
	VerifyBackup(ctx context.Context, id string) (*VerifyResult, error)
}

type CompressionType string
const (
	CompressionNone   CompressionType = "none"    // default
	CompressionZstd   CompressionType = "zstd"
	CompressionSnappy CompressionType = "snappy"
)
// Validated and recorded in BackupInfo; shard data is stored uncompressed.

type EncryptionType string
const (
	EncryptionNone   EncryptionType = "none"      // plaintext; only by explicit request
	EncryptionAES256 EncryptionType = "aes256"    // AES-256-GCM, authenticated -- the default when Encryption is left empty
)

type BackupStatus string
const (
	BackupStatusPending  BackupStatus = "pending"   // declared; the service never reports it
	BackupStatusRunning  BackupStatus = "running"   // capturing shard snapshots
	BackupStatusComplete BackupStatus = "complete"
	BackupStatusFailed   BackupStatus = "failed"    // see ErrorMessage
)

type BackupRequest struct {
	Destination   string            `json:"destination"`                 // required
	Compression   CompressionType   `json:"compression,omitempty"`
	Encryption    EncryptionType    `json:"encryption,omitempty"`        // empty defaults to aes256 server-side, NOT none
	KeyProviderID string            `json:"key_provider_id,omitempty"`   // the keywrap.Provider to wrap this backup's DEK with; defaults to "software" when KeyRef is set
	KeyRef        string            `json:"key_ref,omitempty"`          // the key reference the named provider resolves; required unless Encryption is explicitly none -- see ../key-wrapping/
	Metadata      map[string]string `json:"metadata,omitempty"`
	ShardIDs      []uint64          `json:"shard_ids,omitempty"`         // empty = every shard loaded on the serving node but a strict tenant's
}

type BackupInfo struct {
	ID            string            `json:"id"`
	Timestamp     time.Time         `json:"timestamp"`
	Size          int64             `json:"size"`
	ShardCount    int               `json:"shard_count"`
	Status        BackupStatus      `json:"status"`
	Checksum      string            `json:"checksum"`
	Destination   string            `json:"destination"`
	Compression   CompressionType   `json:"compression"`
	Encryption    EncryptionType    `json:"encryption"`
	KeyProviderID string            `json:"key_provider_id,omitempty"` // empty for a "none" backup -- see ../key-wrapping/
	Metadata      map[string]string `json:"metadata,omitempty"`
	Duration      time.Duration     `json:"duration,omitempty"`
	ErrorMessage  string            `json:"error_message,omitempty"`
}

type ListBackupsResponse struct {
	Backups []BackupInfo `json:"backups"`
}

type RestoreRequest struct {
	BackupID         string   `json:"backup_id"`                   // required
	TargetShards     []uint64 `json:"target_shards,omitempty"`     // empty = every shard in the backup
	ValidateFirst    bool     `json:"validate_first,omitempty"`
	DecryptionKeyRef string   `json:"decryption_key_ref,omitempty"` // overrides the key reference stored in the backup's own envelope; usually left empty -- see ../key-wrapping/
	AllowPlaintext   bool     `json:"allow_plaintext,omitempty"`    // explicit opt-in to restore a plaintext-stored backup
}

type RestoreResult struct {
	BackupID       string        `json:"backup_id"`
	ShardsRestored int           `json:"shards_restored"`
	Duration       time.Duration `json:"duration"`
	Errors         []ShardError  `json:"errors,omitempty"`
}
type ShardError struct {
	ShardID uint64 `json:"shard_id"`
	Message string `json:"message"`
}

type VerifyResult struct {
	Valid            bool     `json:"valid"`
	ChecksumMatch    bool     `json:"checksum_match"`
	ExpectedChecksum string   `json:"expected_checksum"`
	ActualChecksum   string   `json:"actual_checksum"`
	Errors           []string `json:"errors,omitempty"`
}
```

`Client.Backup()` in `sdk/go` returns the `BackupClient`, or nil when the active
transport does not implement it.

The service behind it is `service.BackupServicer`, implemented by
`service.BackupService` (`service.NewBackupService`). Its composition options
are `WithBackupSink`, `WithAuditLogger`, `WithAuditFailurePolicy`,
`WithKeyWrapRegistry`, `WithKeyWrapProvider`, `WithKeyDir` and `WithIDGenerator`.
A live restore also needs a `service.ShardRestarter`, set on the snapshot
provider by `WithShardRestarter` or `SetShardRestarter`; without one every shard
is refused.

## Invariants

- **`ListBackups` is newest first.**
- **Empty `ShardIDs` means every shard loaded on the serving node except a
  strict tenant's ([Strict tenants](#strict-tenants)); empty `TargetShards`
  means every shard in the backup.**
- **Create is synchronous.** It returns when the backup is `complete` or
  `failed`.
- **`aes256` is the default.** An empty `Encryption` is `EncryptionAES256`.
  Plaintext needs an explicit `EncryptionNone`, is logged at WARN, and is
  audited where an audit logger is configured.
- **No key, no backup.** `Encryption` empty or `aes256` without a `KeyRef` is
  refused. `KeyRef` is a reference, never key bytes: for the `software`
  provider, the bare name of a file in the server's key directory. See
  [../key-wrapping/](../key-wrapping/architecture.md).
- **Restore finds its own key.** The envelope records the key reference;
  `DecryptionKeyRef` only overrides it.
- **A plaintext backup is restored only with `AllowPlaintext`.**
- **`Valid` means the checksum matches and the backup is `complete`.**
  Verification needs no key, and a mismatch is a result, not an error.
- **Every target shard is authenticated and decrypted before any is imported.**
  A failure there is a typed error and imports nothing.
- **Imports are per shard.** A refused or failed import is a `ShardError` in
  `RestoreResult.Errors`, the remaining shards are still attempted, and
  `RestoreBackup` returns a nil error. `ShardsRestored` counts the rest.
- **A live restore refuses shard 1, a shard with more than one voting replica,
  and a shard this node's database shard manager does not run.**
- **Restore never moves a shard back.** A live restore of an artifact not newer
  than the shard's recorded snapshot is refused with `StaleSnapshotImportError`,
  and the shard is restarted unchanged and not counted in `ShardsRestored`. Only
  the boot-time restore skips such an artifact: it logs a warning and the node
  starts from its own state.
- **Backups are full, never incremental.**
- **Raft mode only.** A standalone server has no backup service; see
  [api.md](api.md#raft-mode-only).

## Permission model

| Permission | Gates |
|---|---|
| `backup:create` | creating a backup |
| `backup:list` | listing backups |
| `backup:read` | reading one backup's metadata |
| `backup:verify` | verifying integrity |
| `backup:delete` | deleting a backup |
| `backup:restore` | **restoring** — separate because it overwrites shard state |

Every `backup:*` permission is `ScopeCross`
(`pkg/permission/cluster_admin_scope.go`): only an identity of the `system`
tenant can exercise it. A backup is taken of shards, not of a tenant, so it can
hold several tenants' data.
`TestClusterAdmin_TenantGrantedPermissionsAreDenied` in `pkg/auth/rbac` proves
the refusal.

### Strict tenants

A shard snapshot carries its group's records decrypted, so a platform backup
of a strict tenant's group would hold that tenant's data under an operator's
key. `BackupService` therefore refuses one
(`service.SetPlatformBackupGuard`, wired where the dedicated-shard factory
is). A tenant is strict by `tenant.EffectiveIsolationPolicy`; the policy
governs isolated tenants only.

- A create or restore that names a strict tenant's shard is refused whole,
  before any shard is captured or imported.
- A create that names no shard covers every shard except a strict tenant's;
  `ShardCount` is the number captured.
- A restore with no target of a backup that holds a strict tenant's shard is
  refused; name the other shards.
- A shard whose owner or whose owner's policy cannot be read is refused.

**Not built:** the tenant's own backup under a tenant-only permission and the
tenant's key, so a strict tenant's groups have no backup yet. The offline
`qrdbd start --restore-backup-id` flow runs before the tenant service exists
and does not make this check.

## Error semantics

Every one of these fails closed. [api.md](api.md#status-and-error-mapping) has
the status codes. The types are in `pkg/service` unless noted.

| Error type | Condition |
|---|---|
| `BackupEmptyDestinationError` | `Destination` empty on create |
| `BackupEmptyIDError` | ID empty on get, delete, verify or restore |
| `BackupInvalidCompressionError`, `BackupInvalidEncryptionError` | unsupported type |
| `BackupEncryptionRequiredError` | `Encryption` empty, no `KeyRef` |
| `BackupEncryptionKeyRequiredError` | `Encryption` is `aes256`, no `KeyRef` |
| `BackupKeyDirNotConfiguredError` | the `software` provider is needed and the server has no key directory |
| `BackupCreateError` | snapshot capture, sealing or the sink write failed |
| `BackupStrictTenantError` | a create or restore names a strict tenant's shard |
| `BackupShardOwnerUnresolvedError` | a shard's owner, or the owner's isolation policy, cannot be read |
| `BackupNotFoundError` | no backup with that ID, on any repository |
| `BackupChecksumMismatchError` | the `ValidateFirst` check failed |
| `BackupDecryptionFailedError` | unregistered key provider, or a key reference that does not resolve or unwrap |
| `BackupEnvelopeVersionError`, `BackupManifestInvalidError`, `BackupManifestAlgorithmError` | the envelope or its sealed manifest is unknown or tampered |
| `BackupMetadataMismatchError` | the metadata and the stored backup disagree |
| `BackupVerificationFailedError` | a target shard failed verification; wraps `BackupShardIntegrityError` or `BackupShardNotFoundError` |
| `BackupPlaintextRestoreNotAllowedError` | plaintext backup, no `AllowPlaintext` |
| `BackupRestoreError` | the context was cancelled, or the checksum check could not run |
| `ShardSnapshotError`, `ShardSnapshotTimeoutError`, `BackupUnsupportedError` | the raft host could not snapshot, export, import, stop or restart the shard; after a failed restart **the shard may be down** |

These reach a caller only as text in `RestoreResult.Errors`:

| Error type | Condition |
|---|---|
| `OnlineRestoreSystemShardError` | shard 1 |
| `OnlineRestoreReplicatedShardError` | more than one voting replica |
| `OnlineRestoreUnsupportedError` | the server cannot stop and restart shards |
| `StaleSnapshotImportError` | the shard's recorded snapshot is as new as the backup's, or newer |
| `OnlineRestoreRollbackError` | the import failed and the shard did not restart; **the shard may be down** |

The boot-time restore returns, from `cmd/qrdbd`:
`RestoreBackupSourceRequiredError` (no `--backup-dir` or `backup.destination`),
`RestoreBackupVerifyError`, `RestoreBackupShardNotInArtifactError` (the backup
has no system shard) and `RestoreBackupError`, which names the phase that failed.

A create that fails while capturing or storing is recorded as `failed` with
`ErrorMessage`, in process memory only. With a sink, `ListBackups` reads the sink
and does not show it; `GetBackup` on the same process does. A create refused
earlier, by validation or its key, is not recorded.

## Configuration

The durable sink is a composition seam, `service.BackupSink`. The per-request
`Destination` does not select it. It comes from one of two exclusive sources:

- `qrdbd start --backup-dir <dir>` roots a file-backed `backupsink.Sink`.
- `backup.destination` (`config.ObjstoreConfig`: `provider`, `settings`,
  `credentials.key_file`/`secret_file`) is opened by
  `lifecycle.OpenBackupDestination` into a go-objstore-backed
  `backupsink.Sink`, in `cmd/qrdbd` and in `sdk/go/node` (both constructors;
  the node closes the store in `Close`). The provider is required and has no
  data-directory default. A provider this binary does not open (an unknown
  name, or a backend its build tags leave out) is refused while the
  configuration loads, by `qrdbd start` and by `NewStandaloneNode` and
  `NewClusteredNode` alike, with `*config.ValidationError` on
  `backup.destination.provider` wrapping `*objstore.UnsupportedProviderError`.
  A provider that fails to open (including an unreadable credential file) is
  `lifecycle.BackupDestinationError`, which names the provider and wraps the
  cause. A credential pasted under `settings` is refused earlier, at
  configuration validation. A `local` destination's directory tree, including
  its `<path>.journal` sibling, is created owner-only (directories 0700,
  objects 0600), and a root group or other users can access is refused with
  `objstore.GroupAccessibleRootError`.

Both sources set is `BackupDestinationConflictError` (`cmd/qrdbd` for
`--backup-dir` plus `backup.destination`; `sdk/go/node` for
`backup.destination` plus `WithBackupSink`). `qrdbd start --restore-backup-id`
with neither is `RestoreBackupSourceRequiredError`, which names both. An
embedded node with no destination has no sink unless the embedder passes
`node.WithBackupSink` (or `server.WithBackupSink`), forwarded in the
standalone and the clustered boot paths. Without one, backups live in process
memory only. See [extension-seams](../release/extension-seams.md).

The `software` key provider reads its files from `qrdbd start --backup-key-dir`,
or `service.WithKeyDir` when embedded.

## Persistence

A backup is its `BackupInfo` (ID, timestamp, size, shard count, status,
checksum, destination, compression, encryption, key provider ID, metadata), the
stored bytes of each captured shard, and, unless it is an `EncryptionNone` backup, a
`BackupEnvelope`: the format version, provider ID, key reference, wrapped DEK,
and a manifest sealed under the DEK that records the algorithm, backup ID,
destination and the SHA-256 digest of each shard's stored bytes. `Checksum` is
SHA-256 over the stored (for an encrypted backup, ciphertext) bytes of every
shard in shard-ID order.

`pkg/service/backupsink` stores three objects per backup: `meta/<id>` (the
`BackupInfo`, JSON), `data/<id>` (the shard bytes, gob) and, for an encrypted
backup, `envelope/<id>` (JSON). `meta/<id>` is written last and deleted first, so
a listed backup is a whole one.

**Compatibility**: the shard snapshot format is the compatibility surface.
Restoring onto a materially different topology is not a supported migration
path.

## Test strategy

- **Unit**: create with each compression and encryption combination, the
  default-with-no-key refusal, the explicit-encryption-with-no-key refusal,
  the wrong-key-reference refusal (`*BackupDecryptionFailedError`) and the
  tampered-shard-ciphertext refusal (the DIFFERENT
  `*BackupVerificationFailedError` wrapping `*BackupShardIntegrityError` —
  see [../key-wrapping/engineering.md](../key-wrapping/engineering.md)),
  the plaintext-restore-without-opt-in refusal
  (`*BackupPlaintextRestoreNotAllowedError`), checksum computation and
  mismatch detection, selective shard capture and restore, per-shard error
  reporting, and `ListBackups` ordering.
- **The encryption-required refusals are security tests.** They stop a
  backup being written in plaintext by omission.
- **Conformance**: per-transport coverage of the three encryption scenarios
  (default with no key refused, default with a key encrypts and restores,
  explicit `none` writes plaintext and warns/audits) lives in
  `sdk/go/conformance`.
- **Integration**: `make integration-test-backup-restore` runs
  `backup_cli_test.go`, `backup_restore_test.go`,
  `backup_destination_cli_test.go` and `backup_raft_database_test.go` in
  `test/integration`. The last restores a raft database's own shard onto a
  replacement node with an online restore. CI runs them in the
  `integration-features` job (`.github/workflows/ci.yml`), in the entry whose
  feature list includes `backup-restore`, and `ci-gate` requires that job in the
  full tier: on pushes to `main`, the merge queue, the nightly schedule and
  dispatches on `main`. A pull request runs it only with the `ci:full` label and
  a changed integration path. A docs-only or web-only change skips it.
- **Cloud destinations**: the Azure, GCS and S3 `backup.destination` paths run
  against in-process stubs in `sdk/go/node` under the build tags `azureblob`,
  `gcpstorage` and `awss3`, via `make test-objstore-cloud`. CI runs it in the
  `test-tags` job.

## Observability

- `BackupInfo.Status` (`running`/`complete`/`failed`) plus
  `ErrorMessage` and `Duration` are the operational signals.
- `VerifyResult` reports expected and actual checksums, not just validity.
- `RestoreResult.ShardsRestored` and `Errors` give a precise post-restore
  picture.
- A plaintext create or restore is recorded as a `backup.create` /
  `backup.restore` audit event where a compliance audit logger is configured
  (`service.WithAuditLogger`; see [../audit/](../audit/architecture.md)): one
  record before the operation and one with its outcome.
