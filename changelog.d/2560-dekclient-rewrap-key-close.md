Added:

- feat(dek): the Go SDK's `DEKClient` replaces a wrapped key on every
  transport: `TenantDEKRewrapKey` wraps one version of a named key, or of the
  default keyring, under the key-encryption key configured now. Stored
  ciphertexts still decrypt. It needs `dek:rewrap-key`. A type that implements
  `DEKClient` must add the method (#2560).
- Over MCP, a refused `DEKClient` or ABAC policy call returns a `RequestError`
  whose `StatusCode` is the server's code, so a caller can tell a replacement
  that lost to another writer (`ABORTED`) from other refusals (#2560).
- For a composer moving to this release, the named-key lifecycle adds
  (#2560):
  - `DEKClient` methods `TenantDEKCreateKey`, `TenantDEKListKeys`,
    `TenantDEKDisableKey`, `TenantDEKDestroyKey` and `TenantDEKRewrapKey`, and
    `KeyName` on the status, rotate, encrypt and decrypt requests;
  - node options `node.WithDEKProviderID` and `node.WithDEKKeyRef`;
  - permissions `dek:create`, `dek:disable`, `dek:destroy` and
    `dek:rewrap-key` (built-in Admin role), and `dek:list` (Admin and
    Operator).
