Changed:

- **Verifying an encrypted backup authenticates its manifest (#1777).** Verify
  now opens the backup's sealed manifest and checks every stored shard, or
  every unit of a standalone node's backup, against it. A backup with a missing
  envelope, a manifest that cannot be opened, or a missing, altered or unlisted
  artifact is reported invalid with the reason, even when its checksum
  matches. The server needs the backup's key to verify it. An offline restore
  verifies with `--restore-decryption-key-file` when it is given.
