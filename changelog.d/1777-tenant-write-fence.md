Changed:

- **A standalone backup holds isolated tenants' writes (#1777).** While a
  standalone node takes the cut of a backup, an operation on an isolated
  tenant's home store and a write to a volume tenant's databases are refused
  with a retryable error and write nothing. The backup waits for the operations
  already running. A node that holds a tenant other than the system tenant
  refuses the backup.
