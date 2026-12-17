Fixed:

- **The pre-catalog upgrade runbook no longer loses data (#2589).** The
  databases user guide's steps for a node refused with
  `UnmigratedDatabasesError` now export keys with their values and load them
  with `batch import --key-field key --value-mode field --value-field value`
  (raw key-value data only; collections and SQL have their own steps), stop
  writers before the export and check it restores, take the raft backup on a
  `qrdbd --backup-dir` repository and verify it before shutdown, list every
  legacy `meta.json` at both depths startup scans (tenant directories are
  named by the SHA-256 digest of the tenant ID), and move the old directories
  aside rather than delete them until the recovery is confirmed.
