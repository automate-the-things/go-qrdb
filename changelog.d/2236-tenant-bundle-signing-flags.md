Added:

- feat(tenant): `qrdbd start --tenant-bundle-signing-key` and `--tenant-bundle-trust` name the Ed25519 key a tenant export is signed with and the public keys a tenant import accepts, each a file inside `--backup-key-dir`; an embedded node sets them with `server.WithTenantBundleSigning`. A node with only one of the two, or with a key file that is missing, unreadable or malformed, does not start, and the error names the flag and the path. No transport serves tenant export or import yet.
