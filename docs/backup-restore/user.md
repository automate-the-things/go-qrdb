# Backup and Restore — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-21
> Conflicts with this document are defects. Fix them here first.

Test reference: `make integration-test-backup-restore`; coverage row: `test/integration/COVERAGE.md` `[backup-restore](../../docs/backup-restore/)`.

Capture shard state to somewhere else, check it is intact, and put it back.
This is disaster recovery. For undoing a handful of keys, use
[`kv restore`](../key-value/user.md) instead — that is a different operation.

## Prerequisites

- **Either run mode.** In raft mode a backup is a set of shard snapshots. A
  standalone node (`mode: standalone`) has no shards: its backup is a set of
  units (the `system` unit, one `tenant` unit per isolated tenant, and the
  `audit` trail) through the same `qrdb backup` commands; see
  [standalone.md](standalone.md) for what a unit holds, restore by tenant and
  database, and boot restore.
- A reachable server, client certificates, and the relevant `backup:*`
  permissions. Note `backup:restore` is a separate grant from `backup:create` —
  restore overwrites shard state.
- For backups that outlive the daemon process, start `qrdbd` with
  `--backup-dir <dir>` or a `backup.destination` block in its configuration
  (object storage, see [Backups on object storage](#backups-on-object-storage)).
  Without either, backups are held in memory only.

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
qrdbd start --backup-key-dir /etc/qrdb/keys --backup-dir /var/lib/qrdb/backups ...
```

Or, for backups on object storage, leave `--backup-dir` off and name a
`backup.destination` in the configuration file instead (see
[Backups on object storage](#backups-on-object-storage)):

```bash
qrdbd start --backup-key-dir /etc/qrdb/keys --config /etc/qrdb/qrdbd.yaml ...
```

From the CLI, naming the file by NAME, not path:

```bash
qrdb backup create --destination /backups/daily --encryption-key-file backup.key
qrdb backup list
```

Record the `id`. You will need it to verify or restore.

## Common tasks

**A nightly backup.** Encrypted (the default), labelled so you can tell it apart.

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

An unverified backup is a backup you have not got. Verification recomputes the
checksum and compares — the result shows you both values.

**Restore everything, checking first.**

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --validate
```

`--validate` runs verification before touching any shard, so a corrupt backup
aborts instead of half-applying.

**Restore only some shards.**

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --shards 1,2 --validate
```

**Restore an encrypted backup.** No key flag needed — qrdb remembers which
key file a backup was wrapped under and resolves it automatically.

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --validate
```

Supply `--decryption-key-file` only to OVERRIDE the stored reference (the
key file moved, or you're restoring on a different machine):

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --decryption-key-file backup.key --validate
```

**Write a backup in plaintext, deliberately.** Only when you have a specific
reason to — a backup covering the system shard carries the cluster CA and
every tenant's login CA key material in the clear.

```bash
qrdb backup create --destination /backups/scratch --encryption none
```

The CLI prints a warning when you do this, and the server logs it (and
audits it, where a compliance audit trail is configured). Restoring a
plaintext backup is refused unless you add `--allow-plaintext`:

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --allow-plaintext --validate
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

**Restore at boot on a sealed node.** `qrdbd start --restore-backup-id <id>`
runs the full restore before any listener opens. When the system barrier
needs a passphrase to unseal, the node does not open its usual unseal
listener for it: it unseals offline, from `--unseal-credentials-file`, a
file holding the passphrase or `-` to read it from stdin. One trailing
newline is stripped. On an empty data directory the boot initializes the
barrier with that passphrase and runs the admin bootstrap ceremony
in-process first, which needs `--restore-admin-cert-file`,
`--restore-so-pin-file` and `--restore-user-pin-file` as well; see
[standalone.md](standalone.md#boot-restore-onto-an-empty-data-directory)
for the full command. A `shamir`-sealed node must be initialized before
the boot restore.

```bash
qrdbd start --restore-backup-id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --backup-dir /var/lib/qrdb/backups --backup-key-dir /etc/qrdb/keys \
     --unseal-credentials-file /etc/qrdb/unseal.passphrase ...
# or pipe the passphrase in:
qrdbd start --restore-backup-id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --unseal-credentials-file - ... < /etc/qrdb/unseal.passphrase
```

No admin, gRPC or other API listener opens, and a first node does not
advertise its trust anchor to joining nodes, until the restore has ended.
If no credentials are given, or they are empty or wrong, the boot is refused
before any port is bound. Keep the passphrase file readable only by the
`qrdbd` user.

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
# Azure Blob Storage: settings are the go-objstore azure provider's keys (accountName, containerName, optional endpoint for an Azure-compatible service); the account key is the one credential.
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
  pasted under `settings` is refused at startup with an error naming the key,
  not the value. Leave `credentials` out to use the provider's default chain.
- The `s3`, `azure` and `gcs` providers are compiled in only with their
  go-objstore build tags; a provider the binary does not carry is refused at
  startup.
- `qrdbd start --restore-backup-id <id>` reads from whichever source is
  configured.
- An embedding application gets the same behaviour from `sdk/go/node`: set
  `cfg.Backup.Destination` and the node opens it; it cannot be combined with
  `WithBackupSink`.

## Troubleshooting

**"backups are encrypted by default".** You left `--encryption` unset (or
named `aes256` explicitly) and supplied no `--encryption-key-file`. The
default is encrypted, not plaintext, so this is refused rather than minting
a key you don't have or falling back to plaintext you didn't ask for.
Supply a key file, or say `--encryption none` if you actually want
plaintext.

**"encryption key is required when encryption is enabled".** You named
`--encryption aes256` explicitly and supplied no `--encryption-key-file`. The
fix is the same: supply `--encryption-key-file`, or choose `--encryption none`.

**A typed refusal on restore naming the key.** The backup's own stored key
reference did not resolve (the key file is gone, or you overrode it with
the wrong name via `--decryption-key-file`). There is no recovery path
without the matching key file — this is why the key file belongs in your
key management, not only on the machine being backed up.

**Restore aborted with a checksum mismatch.** `--validate` did its job: the
backup is corrupt or truncated, and nothing was written. Try an older backup.

**Restore refused outright, nothing written.** A tampered or missing shard,
a tampered manifest, or a stored-metadata/artifact mismatch all abort the
WHOLE restore with one typed error before anything is imported — restore
verifies every target shard before importing any of them, specifically so
a problem with one shard can never leave another already imported. There
is no partial state to clean up; fix the underlying problem (a wrong key,
a corrupted artifact) and retry the whole restore.

**Restore finished but some shards failed.** This is a different, narrower
case: every shard already passed verification, and the underlying storage
layer itself refused the import for some of them (an operational failure,
not a cryptographic one). The result lists per-shard errors and counts the
ones that succeeded; fix the underlying storage problem and re-run the
restore for just those shards with `--shards`.

**A shard error says `the snapshot is not newer than the one the shard already
holds`.** An online restore cannot take a running shard back to an older
state. The shard was left as it was, with every later write still in place, and
is not counted as restored. To get the backup's older state, start a server on
an empty data directory with `qrdbd start --restore-backup-id <id>`.

**A backup shows `status: failed` in `list`.** A failed create is recorded
rather than discarded, and `error_message` says why.

**Backups keep getting bigger and slower.** Every backup is a **full** capture
of the shards it names; there are no incremental or differential backups, and
shard data is stored uncompressed (`--compression` is recorded, not applied).
Prune old ones.

**`qrdb backup` says the backup service is not configured or not
implemented.** The server was started without a backup service; a standalone
node has one (see [standalone.md](standalone.md)), so check the server's
version and its startup log. A standalone full backup that names a database
on a dedicated local store is refused with `BackupCreateError` (409 over
REST) naming that database
([standalone.md](standalone.md)).

**Restore fails with a format-marker error (`FormatMarkerMissingError`).**
`qrdbd start --restore-backup-id <id> --backup-dir <dir>` and any
`sm_storage: file`/`BackendFile` restore target open the backup directory
through the same `file.New` the data plane uses, which accepts only the hashed
flat layout
([storage-engines/architecture.md](../storage-engines/architecture.md#the-file-engine-a-hashed-flat-content-addressed-layout))
and does not migrate a directory without its format marker. Restore that
backup with the binary that wrote it. A backup made with
`sm_storage: pebble`/`BackendPebble`/`BackendMemory` is unaffected.

**`qrdbd start --restore-backup-id` says it needs a source.** The restore
reads from `--backup-dir` or `backup.destination`; name one. Naming both
refuses the boot with the conflict error naming `--backup-dir` and
`backup.destination`; keep one.

**You want to migrate data to a database with a different engine or backend.**
Backup and restore is the usual route, but note the shard snapshot format is the
compatibility surface — restoring onto a materially different topology is not a
supported migration path. For a logical export, use SQL or `kv range`.
