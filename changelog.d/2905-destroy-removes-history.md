Security:

- **Destroying a named data key removes it from the store's history (#2905).**
  The earlier revisions of the key's record held its wrapped keys until the
  next compaction. The destroy now removes them in the same step, and a read at
  such a revision is refused as compacted. Until every node of the cluster runs
  this release, the destroy is refused as unavailable and nothing is cleared.
  To remove the history of a key destroyed by an earlier release, destroy it
  again. Snapshots and backups taken before still hold the wrapped keys. Every
  destroy is now recorded in the audit log as `dek.key_destroy`; with the
  fail-closed audit policy it is refused when the record cannot be written.
