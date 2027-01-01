Changed:

- **A backup's metadata must name the backup that was asked for (#1777).** A
  restore or a verification reads the metadata from the backup destination and
  refuses it with `BackupMetadataMismatchError` when it names another backup.
- **A standalone restore refuses before it writes (#1777).** It decodes every
  unit of the backup first, then checks all targets and imports under one
  write fence. A full restore also refuses a node that holds data in a unit
  the backup does not have.
