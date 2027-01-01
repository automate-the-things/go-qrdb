Fixed:

- **The Owner role takes no slot of `max_roles` (#3623).** A tenant that holds
  the built-in roles and Owner can create as many custom roles as its limit
  names. Owner was counted as a custom role before; the slot an existing tenant
  record holds for it is freed once, at the tenant's next role create.
- **A user or role slot is given back when its first release fails (#3623).** A
  release that changed nothing is repeated in the background for up to 30
  seconds, and once more before the tenant's next create. One whose outcome is
  unknown is not repeated. Both are logged with the tenant and the resource.
  The delete waits at most one second for the first try, and the retries end
  with the node.
