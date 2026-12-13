Fixed:

- **A remote credential backend keeps each tenant's records apart (#2227).** `Backend.Open` now receives the tenant id, `ForTenant` takes it and refuses the system tenant (`ErrForTenantSystem`), and `credentials.NamespacedStore` gives a remote backend one namespace per tenant. The `credtest` conformance suite fails a backend whose tenants share records.
- **The Go SDK no longer panics on a transport without the credential lifecycle verbs (#2227).** Soft delete, undelete, version destroy, metadata and describe move to `transport.CredentialLifecycleClient`, served by `Client.CredentialLifecycle`, which returns `*transport.CapabilityUnsupportedError` when the transport lacks them; `Credentials()` keeps working on such a transport.
- **A rolling upgrade keeps credential values readable on old members (#2227).** A clustered node writes the sealed credential value format only once the `credential-sealed-values` feature gate is active; until then it writes plaintext, and it reads both formats at all times.
- **The MCP credential lifecycle tools refuse an unknown argument name (#2227),** so a misspelled `versions` no longer destroys every version.
- **A credential backend that is a typed nil is refused (#2227),** as an untyped nil is.
- **Credential lifecycle writes wait for the cluster gate (#2227):** soft delete, undelete, destroy and metadata return `credentials.ErrLifecycleInactive` until `credential-sealed-values` is active.
- **A destroyed credential version leaves the history (#2227),** so retention keeps the older versions, and a credential whose current version is destroyed but has live history is still listed.
- **A credential move settles by its own move ID and stays within one tenant (#2227):** a retry after a lost target acknowledgement finishes the move, a recreated source keeps the target, and a target of another tenant is refused.
- **A credential read returns a value only with the metadata it was read under (#2227);** a rotation between the reads is retried.
- **A cold credential read writes nothing (#2227):** an existing key-wrap key is loaded with Get, so a sealed value reads from a store that refuses writes.
- **A plaintext credential value written before sealing that begins with `QCK1` reads verbatim (#2227),** before and after the sealed format is active.
- **A credential store opened by a remote backend keeps the node's seal check (#2227):** a sealed node, or a seal landing while a read is in flight, returns no value from it.
- **A rebind onto a provider-plaintext credential store leaves a release-on-evidence credential in the earlier store (#2227);** every moved credential records the new store's custody class on its current and every history version.
