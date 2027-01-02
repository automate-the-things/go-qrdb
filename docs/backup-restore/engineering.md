# Backup and Restore — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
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
// Compression is validated and recorded in BackupInfo; shard data is stored
// uncompressed.

type EncryptionType string
const (
	EncryptionNone   EncryptionType = "none"      // plaintext; only by explicit request
	EncryptionAES256 EncryptionType = "aes256"    // AES-256-GCM, authenticated -- the default when Encryption is left empty
)

type BackupStatus string
const (
	BackupStatusPending  BackupStatus = "pending"   // created, not started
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
	ShardIDs      []uint64          `json:"shard_ids,omitempty"`         // empty = all shards but a strict tenant's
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

type RestoreRequest struct {
	BackupID         string   `json:"backup_id"`                   // required
	TargetShards     []uint64 `json:"target_shards,omitempty"`     // empty = all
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

## Invariants

- **`ListBackups` is sorted by timestamp descending** — newest first.
- **Empty `ShardIDs` means all shards except a strict tenant's
  ([Strict tenants](#strict-tenants)); empty `TargetShards` means all shards.**
  There is no separate "everything" flag.
- **Verification recomputes SHA-256 and compares it to the stored checksum.**
  `VerifyResult` reports both values, so a mismatch is diagnosable rather than a
  bare boolean.
- **`aes256` is the default, not `none`.** `Encryption` left empty defaults to
  `EncryptionAES256`; it is never silently treated as plaintext. Plaintext is
  reachable only by setting `Encryption` to `EncryptionNone` explicitly, and
  that choice is logged at WARN and, where a compliance audit logger is
  configured, recorded in the audit trail.
- **Encryption on create is conditional, and the condition is enforced**: a
  request with `Encryption` empty or `aes256` and no `KeyRef` is refused
  (`BackupEncryptionRequiredError` when empty, `BackupEncryptionKeyRequiredError`
  when `aes256` was named explicitly). No path silently writes plaintext.
  `KeyRef` is a provider-resolved reference (the bare NAME of a key file
  inside the server's configured key directory for the built-in
  `"software"` provider, never a path), never raw key bytes — see
  [../key-wrapping/](../key-wrapping/architecture.md) for the full envelope
  design.
- **Restore needs no key material at all, in the common case.** The
  backup's own envelope records the key reference it was wrapped under, so
  `RestoreRequest.DecryptionKeyRef` left empty still resolves and decrypts
  correctly; it exists only to override that stored reference (the key
  file moved, or restore runs on a different node).
- **`ValidateFirst` runs verification before touching shard state.** A checksum
  mismatch aborts the restore rather than half-applying it.
- **Restore authenticates and decrypts every target shard before importing
  any of them.** A tampered or missing shard, a tampered manifest (see
  [../key-wrapping/architecture.md](../key-wrapping/architecture.md#envelope-format)),
  or a stored-metadata/artifact mismatch all abort the WHOLE restore with
  one typed `*BackupVerificationFailedError`/`*BackupMetadataMismatchError`
  and import nothing, so one tampered shard can never leave the shards
  imported before it in place.
- **Restore reports per-shard errors only for an OPERATIONAL import
  failure.** `RestoreResult.Errors` (`[]ShardError`) is populated only once
  every target shard has already passed verification and the underlying
  store refuses the import for some of them -- a narrower case than the
  bullet above, and `ShardsRestored` counts the ones that succeeded.
- **Restore overwrites shard state.** It is the most destructive operation the
  API offers.
- **Backups are full, never incremental.** Each capture is complete for the
  shards it names.
- **A standalone node captures its own store, not shards.** Its backup is
  always encrypted, and a node that is serving refuses a restore. It is
  restored at boot, whole and into an empty data directory
  ([Standalone restore at boot](#standalone-restore-at-boot)).

## Permission model

| Permission | Gates |
|---|---|
| `backup:create` | creating a backup |
| `backup:list` | listing backups |
| `backup:read` | reading one backup's metadata |
| `backup:verify` | verifying integrity |
| `backup:delete` | deleting a backup |
| `backup:restore` | **restoring** — separate because it overwrites shard state |

Every `backup:*` permission is **cross-scope** (`ScopeCross`, declared in
`pkg/permission/cluster_admin_scope.go`): only an identity of the `system`
tenant may exercise it. A backup is taken of shards by id, not of a tenant --
the backup service has no tenant model -- so one backup holds every tenant's
data on those shards, and a restore overwrites every tenant's state. The
routes name no tenant, so under `ScopeSelf` they would admit a holder in any
tenant, and a tenant's SO, holding `roles:create` and `roles:assign`, could
grant `backup:*` to itself.
`TestClusterAdmin_TenantGrantedPermissionsAreDenied` in `pkg/auth/rbac`
proves the refusal.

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

## Standalone restore at boot

`qrdbd start --mode standalone --restore-backup-id <id>` restores a backup of
a whole standalone node, in this order:

1. **The target is checked.** A data directory that holds a store, a tenant
   data root or an audit record is refused with
   `service.RestoreTargetNotEmptyError`, which names what it found, and is
   left as it was. So is a log in `storage.wal_dir`, or anything in the
   directory of a local object store (`storage.objstore.settings.path`), when
   the node's backend writes there. A path that cannot be read is refused too.
2. **The audit trail is imported**, before the node opens its own on the file:
   the active file and every rotated file the backup holds.
   Until the restore is complete the node holds its own audit records back.
   It holds at most 4096; one more fails the start.
3. **The system store is imported** into the empty store, before the engine is
   built: the engine reads its revision and its leases from the store once.
4. **The node opens its trail** behind the backup's records and starts. The
   member join listener and every API listener open only now.

The backup is verified before each of the two imports.

- **A failed restore ends the start.** A step that fails is
  `RestoreBackupError` with its phase, or `RestoreBackupVerifyError` for a
  backup that does not verify.
- **A failed restore takes its audit trail back**, so the file is again absent
  or empty and no rotated file is left. A trail that another process has open,
  or with a file that holds more than the import wrote, is left as it is, and
  the error is logged. A failure before the system store is opened can be retried with
  the same command. After a later one the store's directory exists, and the
  retry is refused with its path: remove that directory first.
- **A node that is sealed at boot is refused** (`RestoreBackupError`, phase
  `unseal`). An operator unseals through a listener, and none opens before the
  restore is complete. A node with `seal.enabled: true` is sealed on its first
  boot, so restore with `seal.enabled: false`.
- **The flag is for one start.** Drop `--restore-backup-id` once the restore
  is complete: the directory now holds the restored data, so the next start
  with the flag is refused.

The embedded standalone node has no restore at boot yet.

## Error semantics

| Error type | Condition | Fails closed? |
|---|---|---|
| `BackupEmptyDestinationError` | `Destination` empty on create | yes |
| `BackupInvalidCompressionError` | unsupported compression type | yes |
| `BackupInvalidEncryptionError` | unsupported encryption type | yes |
| `BackupEncryptionRequiredError` | `Encryption` left empty, no key | **yes** |
| `BackupEncryptionKeyRequiredError` | `Encryption` named explicitly, no key | **yes** |
| `BackupCreateError` | snapshot capture failed | yes |
| `BackupStrictTenantError` | a create or restore names a strict tenant's shard (403, `PERMISSION_DENIED`) | **yes** |
| `BackupShardOwnerUnresolvedError` | a shard's owner, or the owner's isolation policy, cannot be read (403, `PERMISSION_DENIED`) | **yes** |
| `BackupEmptyIDError` | ID empty on get/delete/verify/restore | yes |
| `BackupNotFoundError` | no backup with that ID, including a delete of an unknown ID on every repository (`--backup-dir`, `backup.destination`, in-memory) | yes |
| `BackupDecryptionFailedError` | an unregistered `KeyProviderID` (create or restore), or a bad/wrong key reference — see [../key-wrapping/](../key-wrapping/engineering.md) | **yes** |
| `BackupVerificationFailedError` | a target shard failed verification before import -- wraps `BackupShardIntegrityError` (tampered shard ciphertext, a DIFFERENT error from `BackupDecryptionFailedError` above) or `BackupShardNotFoundError` | **yes** |
| `BackupPlaintextRestoreNotAllowedError` | restoring a plaintext-stored backup without the caller's explicit `AllowPlaintext`/`allow_plaintext` opt-in | **yes** |
| `BackupChecksumMismatchError` | `ValidateFirst` verification failed | **yes** — restore aborts |
| `BackupRestoreError` | context cancelled, or verification failed | **yes** |
| `BackupFullRestoreOnlineError` | a restore of a standalone node that is serving | **yes** |
| `RestoreTargetNotEmptyError` | the target of a standalone restore holds data | **yes** |

A failed *create* records `Status: failed` with `ErrorMessage` rather than
disappearing, so a failed backup is visible in `list` instead of being an
absence somebody has to notice.

## Configuration

`Destination` is a per-request label, recorded with the backup and bound into
the AAD of its manifest and shards; it does not select storage.

The durable sink an artifact is persisted to is a composition seam,
`service.BackupSink`, fed from one of two exclusive sources:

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
  `backup.destination.provider` wrapping `*objstore.UnsupportedProviderError`
  (go-quicbaas: before #1863 this was `*lifecycle.BackupDestinationError`).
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

`KeyRef`/`DecryptionKeyRef` name key material by reference (the bare NAME of
a key file inside the server's configured key directory for the built-in
`"software"` keywrap provider, never a path); they are never raw key
bytes — see [../key-wrapping/](../key-wrapping/architecture.md).

## Persistence

A backup is its `BackupInfo` (ID, timestamp, size, shard count, status,
checksum, destination, compression, encryption, metadata), the stored bytes of
each captured shard, and, unless it is an `EncryptionNone` backup, a
`BackupEnvelope`: the format version, provider ID, key reference, wrapped DEK,
and a manifest sealed under the DEK that records the algorithm, backup ID,
destination and the SHA-256 digest of each shard's stored bytes. `Checksum` is
SHA-256 over the stored (for an encrypted backup, ciphertext) bytes of every
shard in shard-ID order.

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
- **Standalone restore at boot**: `cmd/qrdbd` starts one standalone daemon,
  takes a backup over REST, restores it into a second daemon at boot and reads
  the data back; further tests drive the order of the boot, each refusal, and
  the retry after a failure.
- **The encryption-required refusals are security tests.** They stop a
  backup being written in plaintext by omission.
- **Conformance**: per-transport coverage of the three encryption scenarios
  (default with no key refused, default with a key encrypts and restores,
  explicit `none` writes plaintext and warns/audits) lives in
  `sdk/go/conformance`.
- **Integration**: `make integration-test-backup-restore` runs
  `test/integration/backup_cli_test.go`, `backup_restore_test.go` and
  `backup_raft_database_test.go`, which restores a raft database's own shard
  onto a replacement node with an online restore. CI runs
  them in the `integration-features` shard whose feature list includes
  `backup-restore` (`.github/workflows/ci.yml`), required by `ci-gate` in CI's full tier: on
  every push to `main`, every dispatch on `main`, and every non-draft pull
  request that is not docs-only.
- **Cloud destinations**: the Azure, GCS and S3 `backup.destination` paths
  run against in-process stubs in `sdk/go/node` under the build tags
  `azureblob`, `gcpstorage` and `awss3` via `make test-objstore-cloud`, which CI runs in the `sdk`
  leg of the `test-sdk` job.

## Observability

- `BackupInfo.Status` (`pending`/`running`/`complete`/`failed`) plus
  `ErrorMessage` and `Duration` are the operational signals.
- `VerifyResult` reports expected and actual checksums, not just validity.
- `RestoreResult.ShardsRestored` and `Errors` give a precise post-restore
  picture.
- A plaintext create or restore is recorded as a `backup.create` /
  `backup.restore` audit event where a compliance audit logger is configured
  (`service.WithAuditLogger`; see [../audit/](../audit/architecture.md)).
