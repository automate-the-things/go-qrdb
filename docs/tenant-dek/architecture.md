# Tenant DEK Keyring — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.

A per-tenant, versioned keyring of AES-256-GCM data encryption keys. A caller
encrypts and decrypts its own data through the server; the keys never leave
it.

## Problem

An application layered on qrdb (a secrets manager, a parameter store) must keep
its records encrypted under a key that belongs to the tenant. That needs four
properties that an at-rest barrier alone does not give:

- **The key never leaves the server.** The caller hands over plaintext and gets
  back ciphertext, and the reverse.
- **Rotation keeps old data readable.** A new key version must not strand every
  record written under the previous one.
- **Context binding.** A ciphertext moved from one record to another, or from
  one tenant to another, must fail to decrypt.
- **One key per tenant, scoped by identity.** A caller reaches its own tenant's
  keys and no other's.

## Shape chosen

One keyring per tenant, held as **one record in the tenant's own resolved
store** — the store `tenant.StoreResolver` returns for that tenant, the same one
that holds its users and roles.

```
caller ─► transport ─► service.DEKService ─► dek.Keyring ─► StoreResolver.Resolve(tenant)
                       (tenant scoping)      (versions,       │
                                              AEAD)           ├─ prefix tenant:    "<tenant>/__sys:dek/keyring"
                                                              │                    in the replicated shared store
                                                              └─ isolated tenant:  "__sys:dek/keyring"
                                                                                   in the tenant's home store,
                                                                                   under the tenant's barrier
```

An isolated (`barrier`, `volume` or `raft`) tenant's resolved store is its
home store, whatever its isolation policy: its home group in a cluster, or a
store under its barrier on a standalone node — never the system shard (see
[multi-tenancy architecture](../multi-tenancy/architecture.md), "Strict
tenant isolation — design"). The keyring code is the same; only the store the
resolver hands out differs.

Riding the resolver gives the keyring every property the tenant's identity
already has, with no second mechanism:

| Property | How the keyring gets it |
|---|---|
| Wrapped by the tenant's barrier | An isolated tenant's resolved store encrypts every value with that tenant's barrier. A prefix tenant has no barrier of its own; its record is protected at rest by the system barrier. |
| Replicated | The resolved store is the system shard's replicated KV, or for an isolated tenant in a cluster its home group, which has a replica on every node; a node that joins later serves the tenant once its replica has caught up. Every node holding a replica reads the same keyring, so any node decrypts what any node encrypted, and a rotation or retirement on one node is in force on all of them at the next call. |
| Survives restart | It is a durable KV record, not process memory. |
| Fails closed when sealed | The resolver refuses a sealed tenant; the keyring answers `ErrKeyringUnavailable`. |
| Dies with the tenant | The teardown fence makes the tenant unresolvable, then the barrier destroy and keyspace reclaim remove the record. |

### Application keys are not barrier epochs

The keyring's keys are independent random 256-bit keys, not the barrier's
storage epochs. Rotating or retiring a keyring version never touches the
tenant's stored data, and rotating the barrier never invalidates a keyring
ciphertext. Reusing the barrier epochs was considered and rejected: retiring an
old epoch would also strand any of the tenant's stored data still under it.

### Versions

- **Encrypt** seals under the current version. The first Encrypt (or Rotate)
  creates version 1.
- **Rotate** adds a version and makes it current. Earlier versions keep
  decrypting.
- **Rewrap** moves a ciphertext to the current version without returning its
  plaintext.
- **Retire** destroys an old version's key. The current version is refused.
  Retirement is irreversible, and the keyring cannot know where ciphertexts are
  stored, so the caller rewraps everything under a version before retiring it.

Updates use compare-and-swap on the record, so concurrent rotations on
different nodes each add a version; none overwrites another.

### Key wrapping

Each version's own key is itself a data-encrypting key (DEK), wrapped
under a key-encrypting key (KEK) through
[pkg/keywrap](../key-wrapping/architecture.md)'s `Provider`/`Registry`
seam — the same seam [backup](../backup-restore/architecture.md) uses.
A node that names no provider wraps each tenant's keys under
[the tenant's own wrapping key](#the-tenants-own-wrapping-key). The built-in
`"software"` provider, which a key directory names, is confined to an operator-configured key directory (`dek.WithKeyDir`,
`lifecycle.Infra.DEKKeyDir`, `qrdbd --dek-key-dir`);
`dek.WithKeyWrapRegistry`/`WithKeyWrapProvider` install a
go-xkms-registered hardware or cloud-KMS provider instead — the SAME
registry/provider Backup consumes
(`lifecycle.Infra.KeyWrapRegistry`/`KeyWrapProvider`), so an embedder
registers a hardware KEK once and both consumers resolve it.

#### The tenant's own wrapping key

The built-in `"tenant"` provider (`dek.TenantProviderID`) needs no
configuration. Each tenant has one random 32-byte wrapping key, a record at
`__sys:dek/wrapping-key` in the tenant's own store:

- It is made with `PutIfAbsent` by the first call that mints a data key
  (create, first encryption or rotation), so concurrent first uses on any nodes
  agree on one key.
- It rests behind the tenant's seal, replicates with the store and is destroyed
  with the tenant. While the tenant is sealed the keyring answers
  `*dek.KeyringUnavailableError`.
- No call returns it, and the embedded key-value surface refuses its record.
- `Status` shows `tenant` as the provider and the tenant ID as the key
  reference.

`lifecycle.BuildServices` chooses it when the node sets none of
`Infra.DEKProviderID`, `Infra.DEKKeyDir` and `Infra.DEKKeyRef`. A supplied
`KeyWrapRegistry` that holds a `"software"` provider also names that provider.
`dek.NewKeyring` on its own keeps `"software"` as its default and takes this
one through `dek.WithProviderID(dek.TenantProviderID)`. No registered provider
may claim the ID.

Nothing is migrated: a version keeps the provider its record names, and
[RewrapKey](#replacing-a-wrapped-key) moves a key from a named provider to the
tenant's key or back.

**Each tenant's key reference is tenant-scoped and configurable.**
`dek.WithKeyRef` computes it; the default is the tenant ID itself, which
gives every tenant a distinct KEK reference under the configured provider
with no further composition required. For the built-in `"software"`
provider this means one 32-byte key file per tenant, named after the
tenant's ID, inside the configured key directory.

**The stored record never carries a version's plaintext key** — only its
wrapped bytes, the provider ID that wrapped it, and the key reference it
was wrapped under. `Status` surfaces the provider ID and key reference for
each version (never the key itself), so an operator can audit which KEK
protects which version. Changing the active provider or key reference
(`WithProviderID`, `WithKeyRef`) affects only NEW versions; an existing
version keeps the provider and reference it was wrapped under, and
`Rewrap` moves a ciphertext's key to the current version, wrapped under
the CURRENT provider and reference.

While a new version is being minted, its key exists only in protected memory:
generated into a locked, guard-paged buffer and wrapped from it, never held
in ordinary memory.

**There is no plaintext escape hatch.** Unlike backup, which may create an
explicitly plaintext backup, every tenant DEK keyring version is always
wrapped under a KEK: `Encrypt`/`Rotate` refuse with a typed, server-side
error (`*dek.KeyDirNotConfiguredError`) when the node names the built-in
`"software"` provider but gives no key directory, rather than
falling back to an unwrapped key or an implicit location. An unregistered
provider ID, a bad key reference, or a KEK authentication failure
(wrong KEK, or a tampered wrapped key) collapse into one answer,
`*dek.KeyWrapFailedError` — deliberately not distinguished further, the
same discipline `*AuthenticationFailedError` holds one layer up. Its text
never includes the provider's own error text, which could quote the key; the
cause stays reachable in process through `errors.Is` and `errors.As`.

**A record that stores a version's key in plaintext is refused** with a
typed error, `*dek.LegacyKeyringFormatError`, on every verb that reads it:
never treated as merely corrupt, and never migrated.

### Ciphertext

Opaque to callers. Internally:

```
"QDEK" (4) | format 0x01 (1) | key version, big-endian (8) | nonce (12) | ciphertext | tag (16)
```

The GCM additional data is the 13-byte header, the length-prefixed tenant ID
and the caller's associated data. Changing the version, the tenant or the AAD
fails authentication.

A named key's ciphertext (below) has the same layout with format `0x02`, and
its additional data also carries the length-prefixed key name after the
tenant ID. The default keyring refuses a format-2 ciphertext and a named key
refuses a format-1 one as malformed; forcing the format byte to match still
fails authentication, because the name is bound.

### Named keys

Besides its default keyring, a tenant can hold **named keys**
(`dek.NamedProvider`, implemented by `dek.Keyring`). Each is its own keyring
record, in the same resolved store, at `__sys:dek/keys/<name>`: the same
record format with three more fields, `name`, `disabled_at` and
`destroyed_at`, all omitted from the default keyring's record, which stays
byte for byte as it was. Each name holds its own random keys, so two names in
one tenant, or one name in two tenants, are separate keys: a ciphertext under
one fails authentication under the other, and rotating, disabling or
destroying one leaves the other untouched.

- **Names** are 1 to 128 bytes of `A-Z a-z 0-9 . _ -`, starting with a letter
  or digit; anything else is `*dek.InvalidInputError`. The empty name is the
  default keyring and is refused here. A record whose `name` differs from the
  key it is stored under is corrupt (`*dek.CorruptKeyringError`), as is a
  default-keyring record carrying named-key state.
- **CreateKey** writes version 1 with put-if-absent, so of two concurrent
  creates of one name exactly one wins; the other, and any create of a name
  already taken, is `*dek.KeyExistsError`. An unknown name is
  `*dek.UnknownKeyError` on every other verb.
- **RotateKey**, **EncryptKey** and **DecryptKey** work as their
  default-keyring counterparts. DecryptKey checks the key before it parses
  the ciphertext: an unknown, disabled or destroyed key reports its own
  error for any ciphertext, malformed or not.
- **DisableKey** is one-way: it stamps `disabled_at`, and from then on
  encrypt, decrypt and rotate are refused with `*dek.KeyDisabledError`, which
  carries the timestamp. Disabling again keeps the first timestamp. **Disable
  is not a lock:** an encrypt or decrypt that read the record before the
  disable committed can still finish.
- **DestroyKey** removes every version's wrapped key, provider ID and key
  reference from the record and stamps `destroyed_at`. The record stays as a
  tombstone, so the name stays taken (`*dek.KeyExistsError` on a new create),
  its status still lists the versions, and every use is
  `*dek.KeyDestroyedError`. Destroying again keeps the first timestamp. A
  disabled key can be destroyed; a destroyed key cannot be disabled.
  - The record is kept in a store with revisions, so its earlier revisions
    hold the wrapped keys. Destroy removes them itself:
    - The write of the cleared record and the removal of every earlier
      revision of that one record, with the record's change-log entries,
      commit in one apply batch, as a compaction commits with its apply. No
      state exists in which the key is marked destroyed and its history
      remains.
    - A read of the record at an earlier revision is refused as compacted,
      never answered as absent.
    - The step is a replicated command of the store for one exact key, behind
      a cluster feature. Until the feature is active on every member, destroy
      is refused with the feature error and nothing is cleared. The feature is
      `key-history-erase`. A store that has no such command refuses the destroy
      with `kvstore.ErrHistoryEraseUnsupported`, and nothing is cleared.
    - A destroy that returns an error is finished by repeating it: destroying a
      destroyed key runs the same step again.
    - No transport reaches the removal by itself: only the destroy path calls
      it, and the audit record of the destroy says the history was removed:
      action `dek.key_destroy` with `key_name` and `earlier_revisions: removed`.
      A record that the destroy is permitted comes before it; when that cannot
      be written and the audit failure policy is fail-closed, the destroy is
      refused. A composer's DEK device holds its own records, so the audit
      record of its destroy carries no `earlier_revisions`.
    - The records and history of the tenant's other keys and of its default
      keyring are not touched.
    - Not reached: snapshots and backups taken before the destroy. They hold
      the record as it was.
- **KeyStatus** and **ListKeys** (sorted by name, never the default keyring)
  return names, versions, timestamps, provider IDs and key references, never
  a raw or wrapped key. ListKeys takes the names from the store's key
  listing and reads each record with its own `Get`: a record it cannot read
  fails the call (`*dek.StoreError`) rather than being left out, and it never
  holds or wipes a value a store's scan lends it.

The service answers `*dek.UnsupportedError` if the configured DEK provider
does not implement named keys.

### Replacing a wrapped key

`RewrapKey` (`dek.KeyRewrapper`, implemented by `dek.Keyring`) moves one key
version from the wrapping key its record names to the one configured now, so a
wrapping key can be withdrawn without touching the data. It works on the
default keyring (empty name) and on named keys:

1. Read the record once.
2. Unwrap the version's key under the provider ID and key reference the
   record names for it.
3. Wrap the same key under the configured provider ID and key reference.
4. Write the record with one compare-and-swap against the bytes read.

The data key does not change, so every ciphertext under the version still
decrypts, and it never leaves the keyring: the result is the key's status.

- **One write, no retry.** If the record changed after the read, nothing is
  written and the call returns `*dek.ConcurrentUpdateError`. Of two concurrent
  replacements one wins. The loser reads the status and calls again if needed.
  Only the rewrap makes this promise: a rotation it races may retry and
  succeed.
- **Every replacement changes the record.** It raises the record's `revision`,
  so the guard also holds for a provider that returns the same wrapping for
  the same key. The field is absent until the first replacement. A record
  without it is read as before, and a reader that does not know it ignores
  it; if such a reader then writes the record, the field is dropped and the
  count starts again.
- **A failure changes nothing.** If unwrap or wrap fails, or the provider
  returns an empty wrapped key, the record stays as it was. A configured key
  reference that is empty, or a key reference or provider ID that is not valid
  UTF-8, is refused as `*dek.KeyWrapFailedError` before any provider is
  called: the JSON record could not store it unchanged.
- **It always wraps again.** The keyring cannot tell whether the key behind a
  reference has moved on, so it does not skip a version that already names the
  configured reference. The caller chooses versions from the provider ID and
  key reference in the status.
- A disabled key can be rewrapped. A destroyed key is
  `*dek.KeyDestroyedError`, a retired version `*dek.VersionRetiredError`, an
  unknown version `*dek.UnknownVersionError` and an unknown name
  `*dek.UnknownKeyError`.
- A provider without `dek.KeyRewrapper` answers `*dek.UnsupportedError`.

### Tenant scoping

Every operation acts on the **caller's** tenant: the tenant authentication
bound to the request, or the system tenant for an unbound in-process caller. A
request naming any other tenant is refused with `*dek.CrossTenantError`
(403 / `PermissionDenied`) — including from the system tenant. The permission
model's system-tenant rule lifts self-scope permissions across tenants; the
keyring service deliberately does not.

### Barrier protection `none`

A barrier configured with `none` stores data in plaintext, and so it stores the
keyring record: the keyring follows the barrier's at-rest protection exactly as
identity records do. Encrypt and decrypt still work; what is absent is at-rest
protection of the keys themselves. This matches qrdb's `none`
semantics — a deliberate operator choice for dev/test or OS-level full-disk
encryption, refused by go-xkms's `--require-encryption` gate — rather than
adding a refusal only this feature would make. Operators that need at-rest
protection select a keyed barrier strategy; enabling encryption later migrates
the keyring record with the rest of the tenant's records.

## Alternatives rejected

- **Expose the barrier's epoch AEAD directly.** Least code, but retiring a
  version would endanger the tenant's stored data, and `none` and hardware
  barriers cannot rotate.
- **A replicated cluster-DEK hierarchy.** A second key
  hierarchy beside the barriers, with its own rotation and recovery story, for
  no property the barrier-wrapped record lacks.
- **Cache keys in memory per node.** A node would keep using a version another
  node had just retired. Each call reads the replicated record instead.

## Related

- [engineering.md](engineering.md) · [api.md](api.md) · [cli.md](cli.md) · [user.md](user.md)
- [multi-tenancy](../multi-tenancy/architecture.md) — isolation modes and tenant teardown
- [barrier-seal](../barrier-seal/architecture.md) — the barrier that wraps the keyring's STORED RECORD
- [key-wrapping](../key-wrapping/architecture.md) — the KEK seam that wraps each version's KEY
