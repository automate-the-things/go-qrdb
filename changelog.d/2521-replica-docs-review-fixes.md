Changed:

- **The async-replica docs match the replica API (#2521).** They now document `EtcdSource`, `NewShipper`'s context argument and error return, `Shipper.Replica`, the rule that a stale sample does not count as lag, how the shipper batches records, and the conditions under which a promote is fenced.
