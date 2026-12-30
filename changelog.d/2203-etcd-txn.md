Fixed:

- **An etcd `Txn` compares leases, and decides a put's lease where it applies
  (#2203).** `If(LeaseValue(k) = id)` is evaluated in the transaction's own
  entry, an absent key reading lease 0; it was refused as unimplemented. A
  lease the database does not own refuses the transaction only when the branch
  that names it runs. A transaction nested deeper than one entry may carry is
  refused before it is proposed, and a nested branch's puts and deletes count
  against the storage quota.
