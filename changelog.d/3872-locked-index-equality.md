Fixed:

- **A locking read by an indexed equality returns the rows that match now
  (#3872).** `SELECT ... WHERE v = 'a' FOR UPDATE` and `FOR SHARE` find their
  rows in the latest committed data and apply the condition again once the
  lock is granted. A row that started to match since the transaction's
  snapshot is locked and returned; one that stopped matching or was deleted is
  not returned. Plain reads keep their snapshot, and see a row the transaction
  holds locked as it was locked.
