Fixed:

- **The pass over unfinished tenant creates undoes only the create it selected
  (#2236).** A node that stops during a tenant create leaves a tenant without
  a first admin, and a later pass removes it. The pass now retires the tenant
  in one guarded write that requires the tenant record to be unchanged. A
  create that completes before that write keeps its tenant, and that tenant's
  volume can still be moved to another pool. A store without a guarded write
  compares the record by a read before the first write: there only a create
  that completes before that read is sure to keep its tenant. A running volume
  move refuses the removal, and the tenant's directory stays until the move
  ended.
- **A failed tenant create undoes its first admin together with the tenant
  (#2236).** The tenant create now decides whether the first admin's
  credentials are undone, and undoes them right before it undoes the tenant.
  This also covers a create whose first admin was bound and whose activation
  then failed. A tenant that is kept because it is still being provisioned
  keeps its first admin.
