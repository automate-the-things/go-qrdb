# Backup and Restore — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Capture shard state, check it is intact, and rebuild a lost node from it. This is
disaster recovery. To undo a handful of keys, use
[`kv restore`](../key-value/user.md) instead.

## Prerequisites

- **Raft mode.** A standalone server has no shards to snapshot and runs without
  the backup service.
- A reachable server, client certificates, and an identity of the `system`
  tenant holding the `backup:*` permissions you need. Each verb has its own.
- For backups that outlive the daemon process, start `qrdbd` with
  `--backup-dir <dir>` or a `backup.destination` block in its configuration
  (object storage, see [Backups on object storage](#backups-on-object-storage)).
  Without either, backups are held in memory and lost when the daemon exits.

## Encryption is the default

**Backups are encrypted (`aes256`) unless you say otherwise.** Leave
`--encryption` off and supply `--encryption-key-file` (the NAME of a
32-byte key file inside the server's `--backup-key-dir`, never a path —
see [../key-wrapping/user.md](../key-wrapping/user.md) for the full
key-management story) to keep the default. Want plaintext? Say so
outright with `--encryption none` — that choice is logged and, where a
compliance audit trail is configured, recorded. There is no silent fallback
either way: omitting both the key file and `--encryption none` is refused.

## First run

On the server, before the daemon starts:

```bash
mkdir -p /etc/qrdb/keys && chmod 700 /etc/qrdb/keys
openssl rand -out /etc/qrdb/keys/backup.key 32 && chmod 600 /etc/qrdb/keys/backup.key
qrdbd start --data-dir /var/lib/qrdb/data --backup-key-dir /etc/qrdb/keys --backup-dir /var/lib/qrdb/backups
```

A new node started from flags alone enables the seal barrier: initialize and
unseal it before the first backup (see [first boot](../firstboot/user.md)).

Or, for backups on object storage, leave `--backup-dir` off and name a
`backup.destination` in the configuration file instead (see
[Backups on object storage](#backups-on-object-storage)):

```bash
qrdbd start --backup-key-dir /etc/qrdb/keys --config /etc/qrdb/qrdbd.yaml
```

From the CLI, naming the file by NAME, not path:

```bash
qrdb backup create --destination /backups/daily --encryption-key-file backup.key
qrdb backup list
```

Record the `id`. You need it to verify or restore.

A backup covers the shards loaded on the server you ask. On a multi-node cluster
that may not be every shard. Without a shard list, and `qrdb backup create` has
no flag for one, it also leaves out every shard of a tenant under strict
isolation, even one loaded on that server, and the command does not name what it
left out. Those shards have no backup yet: see the status of
`tenant-only-backups` in [SPEC.md](../SPEC.md), and
[Strict tenants](engineering.md#strict-tenants) for the rule.

## Common tasks

**A nightly backup.** Encrypted, and labelled so you can tell it apart. It does
not cover the shards of strict tenants (see [above](#first-run)).

```bash
qrdb backup create --destination /backups/nightly --encryption-key-file backup.key
```

The backup lands in the server's `--backup-dir` or `backup.destination`;
`--destination` is a label recorded with it. Copy a `--backup-dir` directory
off the machine with your usual tooling; a `backup.destination` on S3, Azure
or GCS is already off it.

Keep `/etc/qrdb/keys/backup.key` somewhere you will still have it when the
machine you are backing up is gone. A backup you cannot decrypt is not a
backup.

**Verify on a schedule, not only when you need it.**

```bash
qrdb backup verify 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --output json
```

The command exits 0 even when the check fails, so have your job read `valid` in
the output. It needs no key. It proves the backup is not corrupt; it does not
prove you still have the key.

**Rebuild a lost node.** Start `qrdbd` on an empty data directory with the
node's usual configuration, the backup location, the key directory and the
backup ID:

```bash
qrdbd start --backup-dir /var/lib/qrdb/backups --backup-key-dir /etc/qrdb/keys \
     --restore-backup-id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --config /etc/qrdb/qrdbd.yaml
```

With `backup.destination` in the configuration, leave `--backup-dir` off. The
daemon verifies the backup, restores the system shard, and only then accepts
connections. If anything fails it does not start. If the node enables the
seal barrier, the new data directory has to be initialized and unsealed as for any
new node before the restore runs.

The system shard is the only one restored this way. Restore a database that has
its own raft shard afterwards, as below. Remove `--restore-backup-id` from the
start command once the node is up; if you leave it, later starts log a warning
and keep the node's own state.

**Restore one database's shard on a running server.** The database must have its
own raft shard with a single voting replica. Find the shard ID, then restore it:

```bash
qrdb database info orders          # ShardID: 1000
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --shards 1000 --validate
```

The shard is stopped while it is restored. `--validate` checks the checksum
first.

**A restore does not undo later writes.** If the shard already holds a snapshot
as new as the backup's, the restore of that shard is refused: the output lists
the shard under its errors, does not count it as restored, and the command exits
non-zero. The shard runs on with the data it had.

**Restore an encrypted backup.** No key flag is needed: the backup records which
key file it was made with. Supply `--decryption-key-file` only when that file has
a new name:

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --shards 1000 \
     --decryption-key-file backup.key --validate
```

**Write a backup in plaintext, deliberately.** Only when you have a specific
reason to — a backup covering the system shard carries the cluster CA and
every tenant's login CA key material in the clear.

```bash
qrdb backup create --destination /backups/scratch --encryption none
```

The server's at-rest encryption does not protect such a backup: shard data is
exported in plaintext. The CLI prints a warning, and the server
logs it. Restoring a plaintext backup is refused unless you add
`--allow-plaintext` (`--allow-plaintext-restore` on `qrdbd start`):

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --shards 1000 --allow-plaintext --validate
```

**See what you have and clear out the old.**

```bash
qrdb backup list --output json          # newest first
qrdb backup get 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43
qrdb backup delete a91d04e6-52c3-4f0b-8e7a-6b3c9f1d2e85
```

There is no built-in scheduler and no retention policy: running `create`,
`verify` and `delete` is your scheduler's job. Deleting an ID the repository
does not hold is refused as not found, never reported as done.

## Backups on object storage

`backup.destination` names the go-objstore provider backups are written to
and restored from. It is the only route to object storage; `--backup-dir`
stays the local file repository. The two are exclusive: set both and
`qrdbd start` refuses to boot with an error naming `--backup-dir` and
`backup.destination` (never a setting value). The provider is required and
has no default path: a backup kept under the data directory dies with it.

```yaml
# A directory outside the data directory (another disk, an NFS mount).
backup:
  destination:
    provider: local
    settings:
      path: /mnt/backups/qrdb
```

```yaml
# Amazon S3.
backup:
  destination:
    provider: s3
    settings:
      bucket: qrdb-backups
      region: us-east-1
    credentials:
      key_file: /etc/qrdb/backup-s3.key-id
      secret_file: /etc/qrdb/backup-s3.secret
```

```yaml
# MinIO (or any S3-compatible store) is provider s3 with an endpoint.
backup:
  destination:
    provider: s3
    settings:
      bucket: qrdb-backups
      region: us-east-1
      endpoint: https://minio.example.com:9000
      forcePathStyle: "true"
    credentials:
      key_file: /etc/qrdb/backup-minio.key-id
      secret_file: /etc/qrdb/backup-minio.secret
```

```yaml
# Azure Blob Storage: settings are the provider's keys; the account key is the one credential.
backup:
  destination:
    provider: azure
    settings:
      accountName: qrdbbackups
      containerName: qrdb-backups
    credentials:
      secret_file: /etc/qrdb/backup-azure.account-key
```

```yaml
# Google Cloud Storage: application default credentials, no files.
backup:
  destination:
    provider: gcs
    settings:
      bucket: qrdb-backups
```

- `settings` keys pass to the provider exactly as written: go-objstore's
  `forcePathStyle` stays camelCase.
- An Azure-compatible endpoint (for example Azurite) is set with
  `settings.endpoint`; GCS reaches an emulator through the
  `STORAGE_EMULATOR_HOST` environment variable of the `qrdbd` process.
- A credential is only ever referenced by file (`credentials.key_file`,
  `credentials.secret_file`, readable only by the `qrdbd` user). A credential
  pasted under `settings` is refused at startup with an error naming
  `backup.destination.settings`, not the value. Leave `credentials` out to use the provider's default chain.
- The `s3`, `azure` and `gcs` providers are compiled in only with their
  go-objstore build tags; a provider the binary does not carry is refused at
  startup.
- `qrdbd start --restore-backup-id <id>` reads from whichever source is
  configured.
- An embedding application gets the same behaviour from `sdk/go/node`: set
  `cfg.Backup.Destination` and the node opens it; it cannot be combined with
  `WithBackupSink`.

## Troubleshooting

**"backups are encrypted by default".** You left `--encryption` unset and
supplied no `--encryption-key-file`. The
default is encrypted, not plaintext, so this is refused rather than minting
a key you don't have or falling back to plaintext you didn't ask for.
Supply a key file, or say `--encryption none` if you actually want
plaintext.

**"encryption key is required when encryption is enabled".** You named
`--encryption aes256` explicitly and supplied no `--encryption-key-file`. The
fix is the same: supply `--encryption-key-file`, or choose `--encryption none`.

**A restore is refused with a decryption error.** The key file the backup names
is gone or is not the same key, or `--decryption-key-file` names the wrong one.
There is no recovery without the matching key.

**Restore aborted with a checksum mismatch.** `--validate` did its job: the
backup is corrupt or truncated, and nothing was written. Try an older backup.

**Restore refused outright.** A tampered or missing shard, a tampered manifest,
or metadata that disagrees with the stored backup fails the whole restore before
anything is imported. Use another backup.

**"online restore of shard 1 refused".** Shard 1 is the system shard, and a
running server cannot restore it. Use `qrdbd start --restore-backup-id`. You also
see this when you leave `--shards` off, because the backup includes shard 1.

**A shard error says `the snapshot is not newer than the one the shard already
holds`.** An online restore cannot take a running shard back to an older
state. The shard was left as it was, with every later write still in place, and
is not counted as restored. To get the backup's older state, start a server on
an empty data directory with `qrdbd start --restore-backup-id <id>`.

**Restore finished but some shards failed.** The output names each shard and why.
The usual causes are shard 1, a shard with more than one voting replica, a
shard that is not a database's own raft shard on this server, or a shard whose
own snapshot is as new as the backup's. If the message says
the shard could not be restarted, that shard may be down: restart the server.

**A failed backup is not in `list`.** With `--backup-dir` or
`backup.destination`, `list` shows only stored backups. The `create` command
returned the error; act on its exit code.

**Backups keep getting bigger and slower.** Every backup is a **full** capture
of the shards it names; there are no incremental or differential backups, and
shard data is stored uncompressed (`--compression` is recorded, not applied).
Delete old ones.

**`qrdb backup` says the backup service is not configured or not
implemented.** The server is standalone. Backups operate on shard snapshots
and there are none.

**Restore fails with a format-marker error (`FormatMarkerMissingError`).**
`--backup-dir` points at a directory in a layout this version does not read. It
accepts only the hashed flat layout
([storage-engines/architecture.md](../storage-engines/architecture.md#the-file-engine-a-hashed-flat-content-addressed-layout))
and does not migrate others. Restore that backup with the binary that wrote it.

**`qrdbd start --restore-backup-id` says it needs a source.** The restore
reads from `--backup-dir` or `backup.destination`; name one. Naming both
refuses the boot with the conflict error naming `--backup-dir` and
`backup.destination`; keep one.

**You want to move data to a different engine, backend or topology.** Backup and
restore does not do that. Export and import the data with SQL or `kv range`.
