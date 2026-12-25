Fixed:

- **The MCP backup tools refuse a shard list they cannot read in full (#3046).**
  `qrdb_backup_create` (`shard_ids`) and `qrdb_backup_restore`
  (`target_shards`) dropped an element that was not a number, converted a
  negative or fractional one, and read a value that was not an array as an
  empty list, which selects every shard: `"target_shards": ["3"]` restored all
  of them. Each is now refused with an error naming the argument, before
  anything is backed up or restored. An absent, null or empty list still
  selects all shards.
