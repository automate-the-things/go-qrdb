Changed:

- **An id is looked up in the caller's own tenant (#2727).** Users, roles,
  groups and auth factors named by id are served from the caller's tenant
  only, without a deployment-wide index of ids. An id is unique in its tenant:
  two tenants may hold the same role id. An auth factor enrolled for a user id
  of another tenant is written in the caller's own tenant, where it gives
  nothing in the other one; it was refused before. The `group.WithIdentityIndex`
  option is removed.
