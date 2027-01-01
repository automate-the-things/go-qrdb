Added:

- **A write is held to its database's size (#3741).** With `max_database_size_bytes` set, a key-value, batch, transaction, collection, time-series or vector write that would take its database past the limit is refused with the quota error for `database_size_bytes`. The tenant's other databases still take writes, and deleting a key makes room. The storage limit of the tenant is checked beside it. In `qrdbd`, a database with a directory of its own is measured by that directory every `tenant.quota_reconcile_interval`.
