Security:

- **The embedded node's services cannot touch the database catalog (#2068).** Every node acts on a catalog record as it applies it, opening, reconfiguring or releasing the database it names. The embedded SDK node's KV, MVCC, transaction and batch services now refuse the whole catalog prefix, as they do the credential store, so a caller holding only `kv:*` permissions cannot open, reconfigure or remove a database; the catalog is written through the node's own store.
