Added:

- **A stored backup can be checked from its destination (#3120).** The Go
  method `BackupService.VerifyStoredBackup` reads the metadata, the shards and
  the envelope back from the destination and compares the recomputed checksum
  with the stored one and with the one the caller kept, so a backup altered
  after it was written is refused even in the process that wrote it. Without a
  destination it answers `BackupSinkRequiredError`.
- **The shards a platform backup may take can be listed (#3120).** The Go
  method `BackupService.PlatformShards` leaves out the shards of tenants under
  strict isolation and names them, and fails when the owner of a shard cannot
  be determined.
