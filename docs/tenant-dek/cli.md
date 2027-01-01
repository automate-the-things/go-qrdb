# Tenant DEK Keyring — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb dek` — the caller tenant's data encryption keyring. All
verbs accept the root persistent flags documented in
[../key-value/cli.md](../key-value/cli.md#global-flags), and `--output json` or
`--output yaml` prints the full response.

| Group flag | Type | Meaning |
|---|---|---|
| `--tenant` | string | The caller's own tenant ID. Optional; any other tenant is refused. |

Ciphertexts and associated data are base64 on the command line.

## `qrdb dek status`

Show the keyring's versions — never key material. STATE is `current` for the
version new encryptions use, `active` for an older version that still
decrypts, and `retired` for one that no longer does. PROVIDER and KEY REF name
the key-wrap KEK that wrapped each version's key, for audit; both are
empty for a retired version. See
[key-wrapping/architecture.md](../key-wrapping/architecture.md).

```bash
qrdb dek status
# tenant acme: AES-256-GCM, current v2
# VERSION  STATE    CREATED               RETIRED               PROVIDER  KEY REF
# 1        retired  2026-10-01T12:00:00Z  2026-10-01T13:00:00Z
# 2        current  2026-10-01T12:30:00Z                        software  acme
```

A node started without `--dek-key-dir` wraps each tenant's keys under the
tenant's own key and shows the provider `tenant`. The built-in `"software"`
provider is named by `qrdbd start --dek-key-dir <dir>`, with one 32-byte key
file per tenant, named after the tenant's ID (see
[key-wrapping/cli.md](../key-wrapping/cli.md)).

## `qrdb dek rotate`

Add a key version and make it current. Earlier versions keep decrypting.
Prints the keyring as `dek status` does.

```bash
qrdb dek rotate
```

## `qrdb dek retire <version>`

Destroy an old version's key. The current version is refused. Rewrap every
ciphertext under the version first: retirement is irreversible. Prints the
keyring as `dek status` does.

```bash
qrdb dek retire 1
```

## `qrdb dek encrypt`

Encrypt under the current version; prints the base64 ciphertext.

| Flag | Type |
|---|---|
| `--plaintext` | string (required) |
| `--aad` | base64 |

```bash
AAD=$(printf 'acme/db/password/v3' | base64)
CT=$(qrdb dek encrypt --plaintext "$DB_PASSWORD" --aad "$AAD")
```

## `qrdb dek decrypt <ciphertext>`

Decrypt; prints the plaintext. `--aad` must equal the value given at
encryption.

```bash
qrdb dek decrypt "$CT" --aad "$AAD"
```

## `qrdb dek rewrap <ciphertext>`

Re-encrypt under the current version without revealing the plaintext; prints
the new ciphertext.

```bash
CT=$(qrdb dek rewrap "$CT" --aad "$AAD")
```
