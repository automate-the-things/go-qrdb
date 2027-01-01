Fixed:

- **An etcd Txn is one atomic transaction (#2197).** Its compares and the ops of
  the branch that runs apply as one entry at one revision, so a create-if-absent
  (`ModRevision == 0`) or a compare on a revision lets exactly one of two racing
  clients win. A compare on an absent key answers revision and version 0. A
  delete-range credits the quota bytes it removes. A lease the database does not
  own answers LeaseNotFound. A range in a Txn honours `limit`, `keys_only`,
  `count_only` and an open range end (`"\x00"`): the limit takes the first keys
  in byte order, and the reply cap is charged on the answer alone. Read options
  wait for the `etcd-txn-read-options` cluster feature; until a rolling upgrade
  activates it, the whole range is read and shaped as before.
