Changed:

- **A backup's metadata must name the backup that was asked for (#1777).** A
  restore or a verification reads the metadata from the backup destination and
  refuses it with `BackupMetadataMismatchError` when it names another backup.
