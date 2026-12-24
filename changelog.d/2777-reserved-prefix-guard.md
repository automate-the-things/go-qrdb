Changed:

- **The permission resource prefix `ext.` is reserved (#2777).** Registering a permission, a scope, a built-in role grant or a duty for a name whose resource starts with `ext.` panics at init. The prefix is kept for permissions registered at run time. An embedder that registers such a name through `sdk.RegisterPermissions` must rename it.
