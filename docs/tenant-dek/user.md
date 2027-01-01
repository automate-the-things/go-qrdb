# Tenant DEK Keyring — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-30
> Conflicts with this document are defects. Fix them here first.

Encrypt your application's data under your tenant's own key without ever
holding the key.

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

Beside its default keyring, your tenant can hold keys with names, for example
one per application. Create one, then pass its name as `KeyName`:

```go
key, err := dekc.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "billing"})

enc, err := dekc.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{
	KeyName: "billing", Plaintext: secret, AAD: aad,
})
dec, err := dekc.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{
	KeyName: "billing", Ciphertext: enc.Ciphertext, AAD: aad,
})
```

Store the name with the ciphertext: a ciphertext opens only under the key that
sealed it. Status and rotate take `KeyName` too, and `TenantDEKListKeys` lists
your tenant's named keys. Retire and rewrap act on the default keyring only.

Two calls end a key's life, and neither can be undone:

- `TenantDEKDisableKey`: encrypt, decrypt and rotate under the name are refused
  from then on (409 / `FAILED_PRECONDITION`).
- `TenantDEKDestroyKey`: the key itself is removed, so nothing sealed under it
  can be decrypted again. The name stays taken.

## Replace a wrapped key

Each version's key is stored wrapped under a key-encrypting key (KEK). When the
operator moves to a newer KEK, new versions use it at once, and old versions
stay under the old one until you replace their wrapping. To withdraw the old
KEK:

1. Move every writer to the new KEK first: every node that can encrypt, rotate,
   create a key or replace a wrapping. A writer left on the old KEK can wrap
   another key under it after you have checked.
2. Read the status of the default keyring and of every named key. Each version
   that is not retired names its `ProviderID` and `KeyRef`.
3. Replace the wrapping of each version still under the old KEK:
   ```go
   st, err := dekc.TenantDEKRewrapKey(ctx, &transport.TenantDEKRewrapKeyRequest{
   	KeyName: "billing", // empty for the default keyring
   	Version: 1,
   })
   ```
4. Check every tenant that uses the old KEK. A configured provider can use one
   KEK for several tenants, and status and list cover only the caller's tenant,
   so repeat steps 2 and 3 as each of them, then read each status again.
5. Withdraw the old KEK only when no version of any of these tenants names it.

The key does not change, so stored ciphertexts still decrypt and need no
rewrite. If the record changed while the call ran, nothing is written and the
call is refused (409 / `ABORTED`): read the status and call again if it is
still needed. A snapshot or backup taken before the replacement still needs the
old KEK.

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
  software provider's key directory (`qrdbd start --dek-key-dir`) or a
  go-xkms-registered hardware/cloud-KMS provider; without either, encrypt
  and rotate are refused. See
  [key-wrapping/user.md](../key-wrapping/user.md).
- **Destroying a named key does not reach copies made before.** The store
  keeps the key at no revision, but a snapshot or backup taken before the
  destroy still holds its wrapped key. Delete those too when the key must be
  gone everywhere.
- **Deleting the tenant destroys the keyring.** Its ciphertexts become
  permanently undecryptable.

## Permissions

`dek:encrypt` and `dek:decrypt` for applications (built-in User and Operator
roles); `dek:rewrap` and `dek:status` for the built-in Admin and Operator
roles; `dek:rotate` and `dek:retire` for the built-in Admin role only. For
named keys, `dek:list` for Admin and Operator, and `dek:create`, `dek:disable`
and `dek:destroy` for Admin only. `dek:rewrap-key`, which replaces a wrapped
key, is for Admin only. See [engineering.md](engineering.md#permissions).
