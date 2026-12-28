Added:

- **The backup key directory is a setting (#3120).** `backup.key_dir` (or
  `QRDB_BACKUP_KEY_DIR`) names the directory `--backup-key-dir` names, for the
  daemon and for the Go node. Two different directories are refused at start.
- **`backup.schedules[]` is read and checked (#3120).** A wrong name, crontab
  schedule, shard list, key reference or timeout is refused with an error that
  names the field. No capture runs from a schedule yet, so a node refuses to
  start with one.
