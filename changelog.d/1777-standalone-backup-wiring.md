Added:

- **A standalone node serves backup (#1777).** `qrdbd --mode standalone` and
  the embedded standalone node now create, list, verify and delete backups,
  with the permissions a raft node asks for, and report the `backup`
  capability. A backup holds the node's own store and its audit trail, with the
  rotated files the node still keeps, as one chain. It is always encrypted, so
  a backup request must name a key (`key_ref`). A restore into a node that is
  serving is refused, and so is `--restore-backup-id` at a standalone start. A
  node that holds a tenant other than the system tenant refuses the backup, and
  a restore that needs one is refused before it writes anything. Vectors and databases kept
  in a store of their own are not in the backup yet, and the backup does not
  report them.
- **A standalone `qrdbd` locks its data directory (#1777).** A second
  standalone process on the same data directory is refused at start.
