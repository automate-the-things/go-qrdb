Fixed:

- **The etcd transaction size limit counts nested transactions (#3617).** A
  `Txn` on the etcd listener whose compares and operations, those of its nested
  transactions included, are over the size limit answers etcd's
  `request is too large` before anything is encoded or proposed. Only the
  outermost compares and operations were counted before.
