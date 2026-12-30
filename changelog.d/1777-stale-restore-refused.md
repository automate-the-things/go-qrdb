Changed:

- **An online restore that changes nothing is refused (#1777).** When a backup's
  snapshot is not newer than the one a shard already holds, the restore now
  reports a shard error and does not count the shard as restored. Before, it
  reported success while the shard kept its current data.
