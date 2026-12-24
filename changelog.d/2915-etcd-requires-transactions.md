Changed:

- **The etcd listener requires a transaction service (#2915).** On a database
  whose service registry offers MVCC but no transactions, the listener now
  refuses to start with `service.CapabilityUnsupportedError`. It used to serve
  puts and single-key deletes there from a separate read and write, so
  `prev_kv` and `deleted` could be wrong when two writers raced. No `qrdbd`
  deployment is composed that way; only a program that registers its own
  database services can see the refusal.
