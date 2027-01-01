Fixed:

- **The Owner role takes no slot of `max_roles` (#3623).** A tenant that holds
  the built-in roles and Owner can create as many custom roles as its limit
  names. Owner was counted as a custom role before.
- **A user or role slot is given back when its first release fails (#3623).** A
  release that changed nothing is repeated for up to 30 seconds. One that still
  fails, or whose outcome is unknown, is logged with the tenant and the
  resource.
