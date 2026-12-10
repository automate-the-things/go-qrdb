Changed:

- **A raft-isolated tenant's database keeps the backend it names, and system-tenant databases are placed (#923).** A create that names a backend keeps it (an unnamed one takes the node's `database_defaults.backend`, then raft); a named local backend is resolved through the common binding resolver and refused with its typed error. The system tenant's creates take the tenant path without plan gates or quotas, and a raft database it creates gets a replicated placement.
