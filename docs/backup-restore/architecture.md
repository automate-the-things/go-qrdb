# Backup and Restore — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Problem

Undoing a few keys (`kv restore`, see
[../key-value/](../key-value/architecture.md)) is not disaster recovery.
Recovering a node needs a point-in-time capture of shard state that can be moved
off the machine, verified on its own, and restored onto other hardware.

## Shape chosen

**Shard snapshots with a manifest.** A backup captures one or more raft shards,
encrypts them, and stores them with a SHA-256 checksum and metadata. It can be
listed, inspected, verified and restored, whole or shard by shard.

```
create   →  snapshot each shard  →  encrypt  →  seal manifest  →  backup sink
verify   →  recompute SHA-256 over the stored bytes  →  compare
restore  →  (optional checksum check)  →  authenticate and decrypt every
            target shard  →  import shard by shard
```

A backup covers the shards loaded on the node that serves the request, except a
strict tenant's (see [engineering.md](engineering.md#strict-tenants)). It is
not a cluster-wide capture. `Compression` is validated and recorded; no
compression is applied.

### Two restore paths

| | Boot-time (`qrdbd start --restore-backup-id`) | Live (`RestoreBackup`) |
|---|---|---|
| Restores | the system shard (shard 1) only | a database's own raft shard |
| When | before any listener opens | on a running server |
| Checksum check | always | with `ValidateFirst` |
| Condition | the raft host is started, the shard stopped, imported and restarted | the shard has one voting replica and is managed by this node |
| Failure | the boot stops | reported per shard in `RestoreResult.Errors` |

The system shard cannot be restored live because the server itself runs on it.
A shard with several voting replicas is refused because importing on one replica
would leave it disagreeing with the others.

**A restore only moves a shard forward.** A live restore refuses an artifact that
is not newer than the snapshot the shard already holds; the restore at boot skips
it with a warning. Restore therefore rebuilds a lost shard; it does not roll a
healthy one back.

### Alternatives rejected

- **Copying the data directory.** Not consistent under load, and it records
  nothing about which shards it holds.
- **A silently minted encryption key.** A create with no key reference is
  refused, naming both ways out: supply a `KeyRef`, or choose `none`.
- **Plaintext as the default.** `aes256` is the default on every surface. `none`
  is an explicit choice, logged at WARN and audited where an audit logger is
  configured, and restoring such a backup needs a second explicit choice.
- **Verification folded into restore.** Verification is its own operation, so it
  can run on a schedule. `ValidateFirst` adds it to a live restore.
- **All-or-nothing import.** Authenticating and decrypting is atomic: one bad
  shard fails the whole restore and nothing is imported. The import that follows
  is not: each shard succeeds or fails alone and is reported by ID.

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| Backup service, checksums, manifest, shard encryption | `pkg/service` | go-qrdb |
| Data-key wrapping | `pkg/keywrap` | go-qrdb |
| Shard snapshot capture and import | `pkg/service` (`ShardSnapshotProvider`, `NewHostShardSnapshotProvider`) over the go-quicraft host | go-qrdb / go-quicraft |
| Stopping and restarting a shard for a live restore | `service.ShardRestarter`, implemented by `server.RaftBackendFactory` | go-qrdb |
| Boot-time restore | `cmd/qrdbd` | go-qrdb |
| Backup repository (`service.BackupSink`) | `pkg/service/backupsink` over any `storage.Storage` | go-qrdb / go-objstore |
| Client surface | `sdk/go/transport` (`BackupClient`) | go-qrdb |

`Destination` is a label recorded with the backup and bound into its
authenticated data. It does not select where the bytes go. That is the node's
backup sink, from one of these exclusive sources:

- `qrdbd start --backup-dir <dir>`: a file-backed store.
- `backup.destination` in the configuration: a go-objstore provider (`local`,
  `memory`, `s3`, `azure`, `gcs`), opened by
  `lifecycle.OpenBackupDestination` for `qrdbd` and for `sdk/go/node`.
- `node.WithBackupSink` or `server.WithBackupSink`: a sink the embedding program
  supplies.

With no sink, backups are held in process memory and die with the process.

## Run-mode dependency

Backup and restore are raft-mode capabilities: they operate on raft shard
snapshots. A standalone server is composed without the backup service. See
[api.md](api.md#raft-mode-only) for the answer on each transport and
[../run-modes/](../run-modes/architecture.md) for the modes.

`pkg/service` also holds the capture of a standalone node
(`StandaloneUnitProvider`), which no backup verb calls yet. It takes the node's
units and its audit trail at one point, inside one write fence. The trail part
is **every rotated file the node still keeps, whole, then the active file up to
its size at that point**, each framed with its name:

- The chain spans the rotated files (see
  [../audit/](../audit/architecture.md#the-chain-across-a-rotation)), so the
  active file alone would verify only from the last rotation. Put back as
  rotated files beside the active one, the trail verifies from its first
  retained record.
- The files are opened inside the fence and read after it. A rotation or a
  prune in between changes nothing in the backup.
- A trail file that cannot be opened or read refuses the backup, with an error
  that names the file. No backup leaves part of the trail out silently.

## CA key material

With the built-in `cakey.SoftwareProvider`, both CA keys are ordinary records in
the system shard: the cluster CA (Key A) under `__sys:cluster_ca/` and each
tenant's login CA (Key B) under `__sys:cert_ca/<tenantID>/` (see
[../certificate-authority/architecture.md](../certificate-authority/architecture.md#the-ca-key-provider-seam-pkgcakey)).
A backup of the system shard contains them, and restoring it brings them back.
There is no separate CA-key export. A CA key held by an injected HSM, TPM or KMS
provider is not in a backup.

**A shard snapshot is exported in plaintext, whatever the seal strategy.**
At-rest encryption is each node's own and is removed on export, so the artifact
can be restored on a node with a different barrier. The backup's own encryption
is the only thing protecting it. A backup of the system shard made with
`--encryption none` holds every CA key in the clear, even on a node whose
storage is encrypted.

## Trust boundaries

- **A backup's bytes are full-data trust.** Whoever can read the backup sink and
  the wrapping key holds every tenant's data on those shards and, with the
  system shard, the CA private keys. No `backup:*` operation returns shard bytes;
  `backup:read` returns metadata. `backup:create` can write a plaintext backup
  to the sink, so grant it only to operators trusted with that data.
- **Every `backup:*` permission is `ScopeCross`.** Only an identity of the
  `system` tenant can use one, because a shard holds more than one tenant's
  data.
- **Holding Key A is holding the cluster's identity.** It can sign a certificate
  for any node, and every peer trusts the chain. Keep backups of the system
  shard encrypted, and keep the wrapping key apart from them.
- **Restore changes shard state.** `backup:restore` is its own grant. A
  boot-time restore needs no permission: it belongs to whoever starts `qrdbd`.
  Onto an empty data directory it installs the backup's system shard, including
  its cluster CA, so a backup from another cluster brings that cluster's CA.
- **The checksum is integrity, not authenticity.** SHA-256 detects corruption.
  AES-256-GCM detects tampering. A backup made with `none` has no tamper
  detection.

See [../key-wrapping/architecture.md](../key-wrapping/architecture.md#envelope-format)
for the envelope and the manifest.

## What this feature deliberately does not do

- **No scheduling and no retention.** An external scheduler drives `create`,
  `verify` and `delete`.
- **No incremental backups.** Each backup is a full capture of its shards.
- **No point-in-time rollback** of a shard that is still healthy.
- **No restore of a replicated shard** on a running cluster.
- **No row-level export.** Use SQL or `kv range`.
- **No topology migration.** The shard snapshot format is the compatibility
  surface; restoring onto a materially different topology is not supported.
