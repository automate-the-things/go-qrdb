Changed:

- **Dropping a database revokes its leases (#2236).** The leases granted in the
  database, and the keys attached to them, go before the rest of its data, and
  the database's catalog record is removed only once none of its leases is
  left. A database created again under the name starts without a lease.
