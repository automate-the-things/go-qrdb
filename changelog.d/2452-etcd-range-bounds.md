Fixed:

- **An etcd key and `range_end` address the same keys everywhere (#2452).**
  Through the etcd listener, `Range`, `DeleteRange` and the compares and
  operations of a `Txn` read a key and `range_end` the same way: the all-keys
  range in a `Txn` includes a key beginning with a 0x00 byte the listener
  accepted, as `Range` does, and a `Txn` compare with a `range_end` holds when
  every key of the range satisfies it instead of being refused as
  unimplemented. A `Txn` range and the `prev_kvs` of a `DeleteRange` answer in
  key order. A `DeleteRange` spanning the SQLite key space deletes the keys of
  the range outside it and no SQLite key.
