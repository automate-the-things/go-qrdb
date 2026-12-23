# Key Wrapping — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Key wrapping has no command group. You use it through flags on `qrdbd start`
and `qrdb backup`. This page covers those flags only; the full commands are in
[backup-restore/cli.md](../backup-restore/cli.md) and
[tenant-dek/cli.md](../tenant-dek/cli.md).

No flag takes key bytes.

## `qrdbd start`

| Flag | Default | Meaning |
|---|---|---|
| `--backup-key-dir` | empty | Directory with the key files for backups. |
| `--dek-key-dir` | empty | Directory with the key files for the tenant DEK keyring. |
| `--restore-decryption-key-file` | empty | With `--restore-backup-id`: name of the key file to use instead of the one stored in the backup. |
| `--allow-plaintext-restore` | `false` | With `--restore-backup-id`: allow a plaintext backup. |

Keep both key directories outside `--data-dir` and `--backup-dir`, so losing
one of those does not lose the keys.

Without `--backup-key-dir`, encrypted backups with the `software` provider are
refused. Without `--dek-key-dir`, `qrdb dek encrypt` and `qrdb dek rotate` are
refused; the keyring has no plaintext mode. The keyring looks for one key file
per tenant, named after the tenant ID.

## `qrdb backup create`

| Flag | Default | Meaning |
|---|---|---|
| `--encryption` | empty, treated as `aes256` | `aes256` or `none`. |
| `--encryption-key-file` | empty | Name of a key file in the server's `--backup-key-dir`. Required unless `--encryption none`. |
| `--key-provider` | empty, treated as `software` | ID of the registered provider that wraps the backup's key. |

`--encryption-key-file` is a name, not a path, and not a file on the machine
where you run `qrdb`. The CLI sends the name and the server opens the file. A
value with a path separator is refused.

```bash
qrdbd start --backup-key-dir /etc/qrdb/keys ...

qrdb backup create --destination /backups/daily \
     --encryption-key-file backup.key
```

With another provider, `--encryption-key-file` carries whatever key reference
that provider expects. The standalone `qrdbd` has only `software`.

`--encryption none` prints a warning to stderr.

## `qrdb backup restore`

| Flag | Default | Meaning |
|---|---|---|
| `--decryption-key-file` | empty | Name of the key file to use instead of the one stored in the backup. |
| `--allow-plaintext` | `false` | Allow restoring a plaintext backup. Without it, the restore is refused. |

```bash
# The backup remembers its key file.
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --validate

# The key file has another name on this server.
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --decryption-key-file backup-copy.key --validate
```

There is no flag to choose a provider. Restore uses the one that made the
backup.

## `qrdb backup get` and `qrdb backup list`

`get` prints a `KeyProvider:` line for an encrypted backup. The `list` table
does not show the provider. Both carry `key_provider_id` in
`--output json` and `--output yaml`.

## What the CLI cannot do

- Register a provider. That happens in code
  ([Injection](architecture.md#injection)).
- Rotate a backup key, or re-wrap an existing backup. Add a key file with a new
  name and use it for new backups
  ([Rotate the key](user.md#rotate-the-key)).
