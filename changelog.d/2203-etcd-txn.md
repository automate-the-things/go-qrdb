Fixed:

- **An etcd `Txn` is one atomic transaction (#2203).** The etcd API answers
  a `Txn` as one entry of the transaction service, so its compares and its
  chosen branch apply at one revision. An absent key compares as version,
  create revision and mod revision 0, so the upstream etcd client's
  create-if-absent and a racing compare-and-swap work as they do on etcd.
