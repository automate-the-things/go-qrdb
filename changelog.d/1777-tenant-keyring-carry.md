Added:

- **A Raft backup carries the recovery keyrings of system-managed tenants
  (#1777).** Such a tenant's barrier is sealed under the node's own barrier,
  which a node that lost its disk cannot open. The encrypted backup now holds,
  for each system-managed tenant with recovery keys, its keyring sealed under
  those keys, and `qrdbd start --restore-backup-id` hands it to the restored
  tenant. A backup is refused while such a tenant is sealed, or when it is
  asked for without encryption. A restore of a backup that carries keyrings
  is refused on a node whose seal is not enabled.
