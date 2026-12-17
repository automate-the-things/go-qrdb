Fixed:

- etcd: the operations inside a `Txn` answer as etcd's do. A put honours `ignore_value` and `ignore_lease` against the key as the entry sees it and answers key-not-found, writing nothing, for an absent key; a branch, nested transactions included, that puts one key twice or puts a key its delete covers is refused with the duplicate-key error; a range applies `sort_order`, `sort_target` and the revision bounds before `limit`.
