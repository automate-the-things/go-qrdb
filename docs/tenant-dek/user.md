# Tenant DEK Keyring — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Encrypt your application's data under your tenant's own key without ever
holding the key.

## First run

The operator gives the built-in software key-wrap provider a key directory
holding one 32-byte key file per tenant, named after the tenant's ID, and starts
the server with it:

```bash
mkdir -p /etc/qrdb/dek-keys && chmod 700 /etc/qrdb/dek-keys
openssl rand -out /etc/qrdb/dek-keys/acme 32 && chmod 600 /etc/qrdb/dek-keys/acme
qrdbd start --dek-key-dir /etc/qrdb/dek-keys ...
```

Then, as a user of tenant `acme` (connect with the root flags such as
`--server`, `--transport`, `--ca-file`, `--cert-file` and `--key-file`):

```bash
AAD=$(printf 'acme/db/password/v3' | base64)
CT=$(qrdb dek encrypt --plaintext "s3cret" --aad "$AAD")
qrdb dek decrypt "$CT" --aad "$AAD"      # s3cret
qrdb dek status
```

The commands are described in [cli.md](cli.md).

## Encrypt and decrypt

```go
dekc := client.DEK()
ctx = sdk.ContextWithTenant(ctx, "acme") // in process; over a network the
                                         // tenant comes from your credentials

aad := []byte("acme/db/password/v3") // bind the ciphertext to where it lives
enc, err := dekc.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{
	Plaintext: secret,
	AAD:       aad,
})
// store enc.Ciphertext; it is opaque and carries its key version

dec, err := dekc.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{
	Ciphertext: enc.Ciphertext,
	AAD:        aad,
})
```

**Choose AAD deliberately.** It is not stored in the ciphertext; you present
it again on every decrypt and rewrap. Bind what must not change without a
re-encryption — typically the tenant, the record's path and its version — so a
ciphertext copied to another record fails to decrypt.

## Rotate

```go
st, err := dekc.TenantDEKRotate(ctx, &transport.TenantDEKRequest{})
```

New encryptions use the new version at once, on every node. Everything
encrypted before still decrypts.

## Retire an old version

Retiring destroys a version's key permanently. qrdb cannot know where your
ciphertexts are, so the procedure is yours:

1. Rotate.
2. Rewrap every stored ciphertext still under the old version:
   ```go
   rw, err := dekc.TenantDEKRewrap(ctx, &transport.TenantDEKRewrapRequest{
   	Ciphertext: stored, AAD: aad,
   })
   // write rw.Ciphertext back; rw.FromVersion tells you what it was under
   ```
   Rewrap never returns the plaintext. A ciphertext already under the current
   version comes back unchanged.
3. Retire the old version:
   ```go
   st, err := dekc.TenantDEKRetire(ctx, &transport.TenantDEKRetireRequest{Version: 1})
   ```

The current version cannot be retired. A ciphertext under a retired version
is refused (409 / `FAILED_PRECONDITION`) from then on.

## Named keys

Beside its default keyring, a tenant can hold named keys. Create, list, disable
and destroy them over REST, gRPC, Unix, QUIC and MCP, or with `client.DEK()`:

```
POST /v1/dek/keys/create   {"key_name": "payments"}
GET  /v1/dek/keys
POST /v1/dek/keys/disable  {"key_name": "payments"}
POST /v1/dek/keys/destroy  {"key_name": "payments"}
```

To read the status of a named key, rotate it, or encrypt and decrypt under it,
add `key_name` to the request. Disable and destroy cannot be undone, and data
sealed under a destroyed key can no longer be decrypted. The CLI has no
named-key operations. See [api.md](api.md).

## What to expect

- **Your tenant only.** Naming another tenant is refused, even for a
  system-tenant administrator.
- **A sealed tenant is unavailable.** While your tenant's barrier is sealed,
  every call answers 503 / `UNAVAILABLE`; unseal and retry.
- **Barrier protection `none`.** The keyring's stored record is kept
  without at-rest encryption, exactly as the rest of a `none` tenant's
  data. Use a keyed barrier strategy if the record must be protected at
  rest. This is independent of key wrapping, below: even under `none`,
  every version's own key is still wrapped under a KEK, never plaintext.
- **Every version's key is wrapped under a key-encrypting key (KEK) —
  there is no unwrapped option.** The operator configures the built-in
  software provider's key directory (`qrdbd start --dek-key-dir`), holding
  one 32-byte key file named after each tenant's ID, or an embedder registers
  a hardware or cloud-KMS provider; without either, encrypt and rotate are
  refused. See [key-wrapping/user.md](../key-wrapping/user.md). The desktop
  app's embedded server needs no setup: the first rotate creates the tenant's
  32-byte key file (mode 0600) in `dek-keys` under the data directory. It
  never replaces an existing file, refuses one of the wrong size or one that
  others may access, and creates none when the file is gone while the tenant
  holds keys (a destroyed named key does not count, a disabled one does).
  Back the file up: without it the keyring cannot be opened.
- **Destroying a named key clears its history, not copies made before.** A
  destroy that succeeds with history erasure enabled (the cluster feature
  `key-history-erase`, active once every member supports it) also removes
  every earlier revision of the key's record, so the store
  holds the wrapped key at no revision. Until the feature is active, a destroy is refused and
  clears nothing. A destroy made on an older version, before history erasure,
  left the earlier revisions in place: destroy the key again after the
  upgrade. The repeat removes them and keeps the first destroy time. A
  snapshot or backup taken before the history was cleared still holds the
  wrapped key. Delete those too when the key must be gone everywhere.
- **Deleting the tenant destroys the keyring.** Its ciphertexts become
  permanently undecryptable.

## Permissions

`dek:encrypt` and `dek:decrypt` for applications (built-in User and Operator
roles); `dek:rewrap` and `dek:status` for the built-in Admin and Operator
roles; `dek:rotate` and `dek:retire` for the built-in Admin role only.
`dek:create`, `dek:disable`, `dek:destroy` and `dek:rewrap-key` are Admin only;
`dek:list` is Admin and Operator. See [engineering.md](engineering.md#permissions).
