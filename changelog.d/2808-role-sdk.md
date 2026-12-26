Added:

- **The Go SDK carries a role's attributes, display name, description and metadata on all six transports (#2808).** `CreateRole` sets them, and `GetRole`, `GetRoleByName` and `ListRoles` return them. On `UpdateRole` a nil field is left as it is, an empty map or a pointer to an empty string clears it, and any other value replaces it whole.
