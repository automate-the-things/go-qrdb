Fixed:

- **A failed backup attempt stays in the list with a repository configured
  (#1777).** `backup list` shows it, newest first, on the node that made the
  attempt until that node restarts, and a delete removes it.
- **Verify and restore read a backup's metadata from the repository (#1777).**
  The node that made the backup reads it there too, so metadata that is missing
  or cannot be read is reported. Metadata that records another backup's ID is
  refused with `BackupMetadataMismatchError` before any artifact is read.
