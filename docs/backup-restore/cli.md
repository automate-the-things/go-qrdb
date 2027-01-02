# Backup and Restore — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb backup` — create, list, get, verify, delete and restore
backups. All verbs accept the root persistent flags documented in
[../key-value/cli.md](../key-value/cli.md#global-flags). The daemon's own
backup flags are under [`qrdbd start`](#qrdbd-start).

**Requires raft mode.** A standalone server runs without the backup service and
refuses every verb (see [api.md](api.md) for the refusal on each transport).

## `qrdb backup create`

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--destination` | string | — (required) | a label recorded with the backup and bound into its authenticated data, e.g. `/backups/daily`; it does not choose where the bytes go (see [`qrdbd start`](#qrdbd-start)) |
| `--compression` | string | `none` | `none \| zstd \| snappy`; validated and recorded, not applied to shard data |
| `--encryption` | string | *(unset)* | `aes256 \| none`; unset is `aes256` |
| `--encryption-key-file` | string | — | **required unless `--encryption none`**: the bare name of a key file inside the server's `--backup-key-dir`, never a path — see [../key-wrapping/cli.md](../key-wrapping/cli.md) |
| `--key-provider` | string | *(unset: `software`)* | the registered `keywrap.Provider` that wraps this backup's data key |

```bash
qrdb backup create --destination /backups/daily --encryption-key-file backup.key

# Explicit plaintext: the CLI warns, the server logs and audits it.
qrdb backup create --destination /backups/scratch --encryption none
```

The command returns when the backup is complete. It captures every shard loaded
on the serving node except those of tenants under strict isolation. Naming shards (`shard_ids`) and attaching `metadata` are
API options with no CLI flag.

The response carries the backup `id` and its `checksum`. Record both.

## `qrdb backup list`

List available backups, **newest first**: ID, timestamp, size, shards, status,
destination. No flags.

```bash
qrdb backup list --output json
```

## `qrdb backup get <id>`

Show one backup: size, shard count, status, checksum, destination, compression,
encryption, key provider, duration, any error message and any metadata. No flags.

```bash
qrdb backup get 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --output json
```

## `qrdb backup verify <id>`

Recompute the SHA-256 checksum and compare it to the stored value. Needs no
key. No flags.

```bash
qrdb backup verify 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --output json
```

**A mismatch is a result, not a command failure**: the command exits 0 and
reports `valid: false` with the expected and actual checksums. A script must
read `valid`.

## `qrdb backup restore`

Restore shards on the running server.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--id` | string | — (required) | backup ID to restore from |
| `--shards` | string | all shards in the backup | comma-separated shard IDs to restore |
| `--validate` | bool | `false` | check the checksum before restoring |
| `--decryption-key-file` | string | — | overrides the key reference stored in the backup; usually left unset — see [../key-wrapping/cli.md](../key-wrapping/cli.md) |
| `--allow-plaintext` | bool | `false` | required to restore a backup stored in plaintext |

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --shards 1000 --validate
```

A live restore works only on a database's own raft shard (ID 1000 and up,
`ShardID` in `qrdb database info <name>`) that has one voting replica. The
server stops the shard, imports the snapshot and restarts it.

- **Shard 1, the system shard, is always refused.** Use
  [`qrdbd start --restore-backup-id`](#qrdbd-start). A restore without
  `--shards` includes shard 1 whenever the backup does, so it reports that error.
- **A shard with more than one voting replica is refused.**
- **A restore does not undo later writes.** A snapshot no newer than the one
  the shard already holds is refused. The shard runs on with the data it had and
  is not counted as restored.

These refusals are per shard: the other shards are still attempted, the output
lists each error, and the command exits non-zero. A checksum mismatch under
`--validate`, a wrong key, a tampered shard or manifest, or a missing
`--allow-plaintext` fails the whole restore before any shard is touched.

## `qrdb backup delete <id>`

Delete a backup by ID. An unknown ID is refused as not found. No flags.

```bash
qrdb backup delete a91d04e6-52c3-4f0b-8e7a-6b3c9f1d2e85
```

## `qrdbd start`

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--backup-dir` | string | — | directory backups are written to and restored from; exclusive with `backup.destination` in the configuration. With neither, backups live in process memory and are lost on exit |
| `--backup-key-dir` | string | — | directory of key files the `software` provider resolves names in; without it a backup or restore that needs a key file is refused |
| `--restore-backup-id` | string | — | restore the system shard from this backup before any listener opens; needs `--backup-dir` or `backup.destination` |
| `--restore-decryption-key-file` | string | — | overrides the backup's stored key reference; a bare name inside `--backup-key-dir` |
| `--allow-plaintext-restore` | bool | `false` | required when that backup is stored in plaintext |

```bash
qrdbd start --backup-dir /var/lib/qrdb/backups --backup-key-dir /etc/qrdb/keys \
     --restore-backup-id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --config /etc/qrdb/qrdbd.yaml
```

The boot-time restore always verifies the checksum first and restores only the
system shard. Any failure stops the boot. If the data directory already holds
the same or a newer snapshot, the restore is skipped with a warning and the
node starts from its own state.

## Permissions

Each verb has its own grant: `backup:create`, `backup:list`, `backup:read`
(`get`), `backup:verify`, `backup:delete`, `backup:restore`. None implies
another, and only an identity of the `system` tenant can use them.

## Integration tests

`make integration-test-backup-restore` runs `backup_cli_test.go`,
`backup_restore_test.go`, `backup_destination_cli_test.go` and
`backup_raft_database_test.go` in `test/integration/`. CI runs them in the
`integration-features` job (`.github/workflows/ci.yml`), in the entry whose
feature list includes `backup-restore`; `ci-gate` requires that job in the full
tier. `test/integration/api/cli_backup_test.go` runs under
`make integration-test-standalone`.
