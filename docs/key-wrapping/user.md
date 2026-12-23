# Key Wrapping — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Every encrypted backup has its own random key. That key is locked under a key
you control, and yours is the only one you manage. This page is about managing
it. For backups themselves, see
[backup-restore/user.md](../backup-restore/user.md).

## Set up a key

Make a key directory on the server, and a 32-byte key file in it. Then start
the daemon with that directory:

```bash
mkdir -p /etc/qrdb/keys && chmod 700 /etc/qrdb/keys
openssl rand -out /etc/qrdb/keys/backup.key 32
chmod 600 /etc/qrdb/keys/backup.key

qrdbd start --backup-key-dir /etc/qrdb/keys ...
```

The daemon's user must be able to read the file.

**Keep a copy of the key file somewhere safe.** Without it, the backups made
with it cannot be recovered. Do not rely on a qrdb backup to hold it.

## Make an encrypted backup

```bash
qrdb backup create --destination /backups/daily \
     --encryption-key-file backup.key
```

Give the file's name, not its path. The server looks for it in its own key
directory.

If your keys are in a secrets manager, have it write the key to a file in that
directory. No flag takes the key itself.

## Rotate the key

Add a new file with a new name, and use it for new backups:

```bash
openssl rand -out /etc/qrdb/keys/backup-v2.key 32
chmod 600 /etc/qrdb/keys/backup-v2.key

qrdb backup create --destination /backups/daily \
     --encryption-key-file backup-v2.key
```

**Never overwrite or delete the old file** while you still need a backup made
with it. Each backup remembers the name of its key file. Old backups stay
locked under the old key; there is no command to move them to the new one.

## Restore

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 --validate
```

You need no key flag. If the key file has another name on this server, give
that name:

```bash
qrdb backup restore --id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 \
     --decryption-key-file backup-copy.key --validate
```

qrdb checks and decrypts every shard before it writes any. With a wrong key or
a damaged backup, nothing is changed. After that check, shards are written one
by one. If one fails there, the others are still restored, and the command
lists the failures and exits with an error.

### Restore at startup

To rebuild a node that lost its data, restore while the daemon starts. The full
procedure is in [backup-restore/user.md](../backup-restore/user.md).

```bash
qrdbd start --backup-dir /backups/dr --backup-key-dir /etc/qrdb/keys \
     --restore-backup-id 3f8e2a1c-7b4d-4e9a-9c61-2d5f0b8a7e43 ...
```

Add `--restore-decryption-key-file <name>` only if the key file has another
name on this server.

## Make a plaintext backup

```bash
qrdb backup create --destination /backups/scratch --encryption none
```

qrdb never does this unless you ask. To restore such a backup, add
`--allow-plaintext`, or `--allow-plaintext-restore` when you restore at
startup.

Both steps log a warning. If the server has an audit trail, both are recorded
there. By default, if the record cannot be written, the backup or restore is
refused.

## Tenant data keys

The tenant DEK keyring locks its keys the same way, with its own directory. It
needs one key file per tenant, named after the tenant ID:

```bash
mkdir -p /etc/qrdb/dek-keys && chmod 700 /etc/qrdb/dek-keys
openssl rand -out /etc/qrdb/dek-keys/acme 32
chmod 600 /etc/qrdb/dek-keys/acme

qrdbd start --dek-key-dir /etc/qrdb/dek-keys ...
```

See [tenant-dek/user.md](../tenant-dek/user.md).

## Keys in hardware or a cloud KMS

The standalone `qrdbd` supports key files only. A product that embeds go-qrdb
can register its own provider. You then choose it for a backup with
`--key-provider <id>`, and pass that provider's key reference in
`--encryption-key-file`. The product chooses the provider for tenant data keys.

## Troubleshooting

| Message | What to do |
|---|---|
| `backups are encrypted by default (aes256)` | Add `--encryption-key-file`, or `--encryption none` if you want plaintext. |
| `no key directory configured` | Restart the daemon with `--backup-key-dir`. |
| `key reference could not be resolved to a usable key` | Check that you gave a name and not a path, and that the file exists, is readable by the daemon, and has exactly 32 bytes. The server log says which check failed. |
| `backup decryption failed` | The key is wrong, the key reference is unusable, the provider is not registered, or the stored key was tampered with. Try the right key file. |
| `is stored as plaintext; restoring it requires an explicit opt-in` | Add `--allow-plaintext` if you trust this backup. Be careful if you expected it to be encrypted: someone may have changed it. |

**I lost my key file.** The backups made with it cannot be recovered.
