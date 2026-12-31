Fixed:

- **Finishing a vector index transaction keeps the log of the others (#3046).** In `pkg/vector/hnsw`, `Commit` and `Rollback` of `IndexTransactionLog` now delete only the stored entries of the transaction they name. Before, finishing `tx1` also deleted the entries of a pending `tx10`, or of any other ID that starts with `tx1`, so a restart could not recover that transaction.
