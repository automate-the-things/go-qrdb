Changed:

- **A database create follows the binding rules (#923).** Creating a database
  for a raft-isolated tenant records the backend the request names instead of
  replacing it with `raft`. A request that names none gets
  `database_defaults.backend`, then `raft`. A combination the tenant's
  isolation refuses (`file`, `objstore`, a raft group over `file`, a raft
  option on another backend) is refused with its typed error before a quota is
  reserved or a file is written. Such a tenant's requests are still served from
  its raft databases only, so leave the backend out or name `raft` for a
  database that is to be used now.
- **The system tenant's raft databases are placed like a tenant's (#923).**
  Such a create is held to the cluster's size, refuses more than one replica
  while join attestation is required, and records a placement entry for its
  replicas. Dropping the database removes the entry.
