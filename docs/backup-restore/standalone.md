# Backup and Restore — Standalone Mode

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-11-28
> Conflicts with this document are defects. Fix them here first.
> SPEC row: `standalone-backup-restore` (#1777), owner approval 2026-11-28 20:50Z.

A standalone node (`mode: standalone`, `tenant.LocalHomes`, no Raft) takes a
consistent, encrypted, online backup of every database and tenant home it
holds, verifies it, and restores it, in full or by tenant and database, onto a
fresh standalone node. The raft path ([architecture.md](architecture.md)) is
unchanged apart from the run mode recorded in its manifest.

## Reuse, not a fork

The standalone path uses the same pieces as the raft path:

| Piece | Shared |
|---|---|
| Service | `service.BackupService` (create, list, get, delete, verify, restore) |
| Destination | `backupsink.BackupSink` over `backup.destination` (`lifecycle.OpenBackupDestination`, #1717) or `--backup-dir` |
| Envelope | a per-backup DEK wrapped through `pkg/keywrap`, a sealed manifest |
| Client surface | `transport.BackupClient` on all six transports |
| CLI | `qrdb backup create|list|get|delete|verify|restore` |

What is new is the unit provider below; it replaces
`service.NewHostShardSnapshotProvider` when the node runs standalone.

## What is captured

A standalone node has no shards. Its backup is a set of **units**, each
addressed by name, never by a synthetic shard ID:

| Unit kind | Content | Address |
|---|---|---|
| `system` | the node's local storage (`lifecycle.NewLocalStorage` / `NewLocalEngine`): every system database as a namespace over the one engine set | database names |
| `tenant` | one isolated tenant at its data root: the records of its home engine (users, roles, CAs, database catalog; keyspace `__home/` in the unit), its barrier's verifiable logs (`service.BarrierLogKeyspace`), the tenant's databases | tenant ID, then database names |
| `audit` | the compliance audit trail file (`audit.OpenTrailIn` in `DataDir`) | none, always captured |

A whole `system` or `tenant` unit also carries the unit's namespaces in the
node's vector store, as the unit's vector part, sealed under the unit's own
key; a whole-unit restore imports them and rebuilds their indexes. A
strict-isolation tenant's vectors therefore stay under the tenant's key with
the rest of its unit (see [Encryption](#encryption)).

A database served from its own dedicated local store (barrier enabled, a non-raft backend and its own `DataDir`) is carried by no unit, so a backup or restore whose selection covers it (a whole unit, or one naming it) is refused with `*BackupCreateError` wrapping `*BackupDedicatedStoreError`, which names the database; selecting the unit's other databases still works.

## Consistency under writes

1. The provider takes one short **node-wide write fence**: the admission the
   tenant encryption migration already uses (`TenantHostRegistry.AdmitHome` /
   `tenant.HomeAdmission`) for every tenant home, and the `LocalBackend`
   applier token for the system engine.
2. Inside the fence it opens one `storage.Snapshot()` per unit and records the
   byte offset of the audit trail. Nothing else happens inside the fence.
3. It releases the fence. Writers were paused only for snapshot creation.
4. It streams every unit from its snapshot outside the fence.

The backup is one consistent point across all units: every write
acknowledged before the fence is in it, none acknowledged after it is.

## Logical capture

Each unit is read **through its barrier** (plaintext records), then sealed
under the backup's envelope key. Physical barrier ciphertext is never copied:
barriers are per node, so a fresh node could not decrypt it. The audit trail
is copied byte-for-byte up to the fence offset.

## Encryption

- Every backup is encrypted. `Encryption: none` is refused in standalone with
  the existing `*BackupEncryptionRequiredError`; `AllowPlaintext` has no
  standalone path.
- The `system` and `audit` units are sealed under the backup DEK.
- Each `tenant` unit has **its own DEK**, wrapped by the same KEK reference.
  A selective restore of one tenant unwraps only that tenant's DEK and never
  unseals another tenant's data (ruling 1350).
- A **strict-isolation** tenant's unit (the tenant's `isolation_policy` is
  `strict`, or the cluster floor is) stays under the **tenant's own key**
  (owner decision DS-11434). Its DEK is wrapped by the tenant's barrier on
  the node, not by the KEK reference. The manifest records the unit with
  `key_holder: tenant` and a `key_id` naming the tenant and its barrier's
  sealing strategy, never key material. The operator key alone cannot open
  the unit.
  - Capture needs the tenant's barrier unsealed. A sealed or absent barrier
    refuses the backup with `*BackupTenantKeyUnavailableError` before any
    unit is captured.
  - Restore unwraps the DEK only through the target node's barrier for that
    tenant; the KEK reference is never tried. If the tenant is not strict on
    the target, its barrier is sealed, or its barrier key is not the one
    that wrapped the DEK, the restore is refused with
    `*BackupTenantKeyUnavailableError` before anything is imported. A
    selective restore (`--tenant`, `--database`) follows the same path.
  - A tenant barrier's key is per node, so a strict unit opens only on a
    node that holds that tenant's barrier key: the node that took the
    backup, with its tenant barrier intact and unsealed. A fresh node cannot
    open it (see [plans/1777.md](../plans/1777.md), DS-11434).
  - A plaintext request covering a strict tenant (`Encryption: none` or no
    key reference on a backup, `AllowPlaintext` on a restore) is refused
    with `*BackupStrictTenantPlaintextError`, classified
    `failed-precondition` on every transport.
  - The unit is still read through the barrier at capture and written
    through it at restore: the platform handles the tenant's plaintext in
    memory while the tenant's barrier is unsealed. Only the archive is held
    under the tenant's key.
- `KeyRef` stays a provider-resolved name; no key material is stored in the
  backup or handled by qrdb beyond the keywrap provider.

## Manifest

The sealed manifest changes outright (ruling 1354, no v1 reader). It records:

- `RunMode`: `standalone` or `raft`;
- for raft, the shard list as today;
- for standalone, the unit set: kind, tenant ID, database names, the unit's
  SHA-256 digest, its wrapped DEK (tenant units), the DEK's key holder
  (`key_holder: tenant` and `key_id` for a strict tenant's unit), and the
  audit offset.

Verification checks the manifest seal, then every unit's digest, before any
import.

## Restore

The target is a **fresh** standalone node.

| Kind | How | Scope |
|---|---|---|
| Full, offline | `qrdbd start --mode standalone --restore-backup-id <id>`, at boot before any listener opens (the `cmd/qrdbd/restore.go` pattern) | every unit and the audit trail |
| Selective, online | `RestoreBackup` with `Tenants` and/or `Databases` | the named units |

- On the CLI: `qrdb backup create|restore --tenant <id> --database <name>`,
  both repeatable, on every transport (REST, gRPC, QUIC, MCP, unix,
  embedded).
- A unit's databases in the manifest are its inventory. With no `--database`
  the whole unit is captured and restored, every key and not only its
  databases' prefixes. With `--database` only those databases' prefixes are,
  from a full backup or from a database backup. The system unit lists its
  databases live: the default database plus every database the node holds.
- The boot restore runs in the boot's order: the audit trail before the
  audit logger opens, the system unit after unseal, the tenant units once
  their barriers and hosts exist, all before any listener opens. A failure
  in any part stops the boot with its error.
- A boot that stops before the restore completes takes back the audit
  trail it imported: removed if it was absent, emptied if it was an empty
  file. A trail that held records before is never touched. If the boot
  stopped after it opened the data stores, they stay, so empty them before
  you run the same command again.
- A sealed node unseals offline: the boot reads the system barrier's
  passphrase from `--unseal-credentials-file` (a file, or `-` for stdin)
  and unseals before any listener opens. No sealed-window unseal listener
  opens during a boot restore. Missing, empty or wrong credentials stop
  the boot with no port bound.
- A target unit that holds any record refuses with `*RestoreTargetNotEmptyError`.
- Tenants are re-created on the target under the target's own barriers, and
  the data is re-encrypted there.
- The audit trail is restored byte-for-byte to the captured offset; records
  the restore itself appends come after it.

### Boot restore onto an empty data directory

Disaster recovery restores onto an emptied data directory, whose system
barrier is not initialized. The boot initializes it and runs the
single-admin bootstrap ceremony in-process, with your own admin
certificate, before the restore and before any listener opens:

```
qrdbd start --mode standalone --data-dir <empty dir> \
  --tls-ca-file ca.pem --tls-cert-file node-cert.pem --tls-key-file node-key.pem \
  --backup-dir <repo> --backup-key-dir <keys> --restore-backup-id <id> \
  --unseal-credentials-file passphrase.txt \
  --restore-admin-cert-file admin-cert.pem \
  --restore-so-pin-file so.pin --restore-user-pin-file user.pin
```

| Flag | Holds |
|---|---|
| `--unseal-credentials-file` | the passphrase the barrier is initialized with (not needed under the `none` seal strategy) |
| `--restore-admin-cert-file` | your admin certificate (PEM), issued by the node's client CA; the ceremony binds it, as the bring-your-own-certificate path of `ceremony initialize` does |
| `--restore-so-pin-file` | the SO PIN |
| `--restore-user-pin-file` | the user PIN |

A PIN file is read through `pkg/util/pinfile`, the check `qrdb` also applies to
its `--so-pin-file`:
a regular file, not a symlink, owned by the user `qrdbd` runs as and private
to it (mode 0600 or stricter on unix; an owner-only DACL on Windows), holding
a non-empty PIN of at most 1024 bytes; one trailing newline is dropped.
Anything else stops the boot with `*BootRestoreBootstrapError` naming the
flag.

- A missing flag stops the boot with `*BootRestoreBootstrapFlagRequiredError`
  naming it; an unreadable or rejected value stops it with
  `*BootRestoreBootstrapError` naming its flag. Nothing listens either way.
- The `shamir` strategy is refused (`*BootRestoreBootstrapStrategyError`):
  its barrier stays sealed until officers unseal it, which needs a
  listener. Initialize such a node first, then boot the restore onto it.
- A node whose barrier is already initialized ignores the three
  `--restore-*` ceremony flags and unseals as above.

## Run-mode refusals

- A restore in either mode of a backup of the other mode refuses with
  `*BackupRunModeMismatchError` (backup mode, node mode). There is no
  conversion.
- A restore of a self-managed tenant's unit (a tenant whose barrier its own
  administrator initializes and unseals) refuses with
  `TenantPostureUnknownError{SelfManaged}`. The restore holds no
  administrator credentials, so it never re-creates the tenant and never
  converts it to auto-unseal (ruling 1873 item 5).
- `BackupRequest` / `RestoreRequest` gain `Tenants []string` and
  `Databases []string`. `ShardIDs` / `TargetShards` in standalone, and
  `Tenants` / `Databases` in raft, refuse with `*BackupAddressingModeError`
  naming the mode.
- Each typed error has an `pkg/api/errclass` row, so every transport returns
  its typed status.

## Test plan

Unit (`pkg/service`):

- capture under concurrent writers is one consistent point; writers block only
  for the fence, released by a channel;
- tenant B's unit does not open with tenant A's unwrapped DEK;
- a tampered manifest or unit is refused before any import;
- both mode-mismatch directions are typed;
- full and selective restore onto a fresh node round-trip byte-identical
  (logical dump of every unit, the audit trail prefix); not-empty refusal.

CLI end to end (`test/integration/standalone_backup_restore_cli_test.go`, every
protocol in `multiProtocols`, `startStandaloneModeNode`, local
`backup.destination`):

- a writer puts sequenced keys in the system database, a second database and
  two isolated tenants while `qrdb backup create` runs; the restored node holds
  an exact acknowledged prefix per unit, values byte-equal;
- with the load stopped, offline full restore and online selective restore of
  one tenant onto fresh nodes compare byte-for-byte with the source;
- `qrdb backup verify` passes, and fails on a corrupted artifact;
- a raft backup restored on a standalone node, and the reverse, refuse with
  the mismatch error;
- `--encryption none` is refused in standalone.
