Added:

- **A standalone node restores a full backup at boot (#1777).**
  `qrdbd start --mode standalone --restore-backup-id <id>` imports the
  backup's audit trail and the node's store before any member or API listener
  opens, then serves the restored data. The data directory must hold no store
  and no audit records; a directory that does is refused and left as it was. A
  restore that fails ends the start. A node that is sealed at boot is refused:
  restore it with `seal.enabled: false`. Drop the flag once the restore is
  complete, because the next start with it is refused. The raft restore at
  boot is unchanged.
