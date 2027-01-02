# Tenant DEK Keyring — Engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Packages

| Package | Role |
|---|---|
| `pkg/dek` | `Provider`, `NamedProvider` and `KeyRewrapper`, the engine seam; `Keyring`, its software default: versions, named keys, the stored record, the AEAD, the KEK wrap/unwrap seam, typed errors. Depends on `pkg/kvstore`, `pkg/crypto/aesgcm`, `pkg/secure` and `pkg/keywrap`. |
| `pkg/service` | `DEKServicer` / `DEKService`: the one place tenant scoping is decided, shared by every transport. |
| `pkg/api/dekwire` | Keyring results to wire shapes. |
| `pkg/api/errclass` | The error classification every transport renders. |
| `pkg/api/{rest,grpc,quic,mcp}` | Transport handlers; `pkg/api/unix` serves the gRPC handlers over a socket. |
| `sdk/go/transport` | `DEKClient` and its request/response types. |
| `sdk/go/transport/{rest,grpc,unix,quic,mcp,embedded}` | Client implementations; gRPC and Unix share `internal/dekconv`. |
| `pkg/server/lifecycle` | Builds `Node.DEK` over `Node.StoreResolver` in both the seal-enabled and seal-disabled branches. |

## Composition

`lifecycle.BuildServices` builds the DEK service when it has a
`StoreResolver` or an injected `DEKProvider`, through `buildDEKService`
(`pkg/server/lifecycle/lifecycle.go`). An injected `DEKProvider` wins
outright; otherwise it builds the keyring with the SAME key-wrap
registry/provider Backup consumes (`lifecycle.Infra.
KeyWrapRegistry`/`KeyWrapProvider`) plus its own key directory
(`lifecycle.Infra.DEKKeyDir`), provider ID (`lifecycle.Infra.DEKProviderID`)
and key reference (`lifecycle.Infra.DEKKeyRef`), and every construction error
is returned as `lifecycle.DEKServiceError`:

```go
if infra.DEKProvider != nil {
    // ...
    return service.NewDEKService(infra.DEKProvider)
}
opts := []dek.KeyringOption{}
if infra.KeyWrapRegistry != nil {
    opts = append(opts, dek.WithKeyWrapRegistry(infra.KeyWrapRegistry))
} else if infra.KeyWrapProvider != nil {
    opts = append(opts, dek.WithKeyWrapProvider(infra.KeyWrapProvider))
}
opts = append(opts, dek.WithKeyDir(infra.DEKKeyDir))
if infra.DEKProviderID != "" {
    opts = append(opts, dek.WithProviderID(infra.DEKProviderID))
}
if infra.DEKKeyRef != nil {
    opts = append(opts, dek.WithKeyRef(infra.DEKKeyRef))
}
keyring, err := dek.NewKeyring(resolver, opts...)
// ...
return service.NewDEKService(keyring)
```

`WithKeyWrapProvider` is skipped when a shared registry is also supplied:
the registry's composer is responsible for populating it (see
[key-wrapping/architecture.md](../key-wrapping/architecture.md#the-tenant-dek-keyring)),
and registering the same provider a second time into the SAME shared
registry object (once by Backup's own init, once by the keyring's) would
collide. `cmd/qrdbd` and `sdk/go/node` pass `server.WithDEKService(svcNode.DEK)`,
which threads it to the REST, gRPC, QUIC, Unix and MCP servers; `sdk/go/node`
also passes `embedded.WithDEKService` so `node.Client().DEK()` works in
process. `server.WithDEKKeyDir`/`CryptoOptions.DEKKeyDir` forward an
embedder's key directory into `lifecycle.Infra.DEKKeyDir` up front, the
same `ResolveCryptoOptions` shape `WithKeyDir`/`CryptoOptions.KeyDir` use
for Backup.

| Setting | Default | Meaning |
|---|---|---|
| `qrdbd start --dek-key-dir` | empty | Key directory of the built-in `"software"` provider. Empty: minting a key is refused (`ErrKeyDirNotConfigured`). |
| `EmbeddedConfig.DEKKeyDir` (JSON `dekKeyDir`), the desktop's embedded server | `dek-keys` | The same directory, relative to the data directory and inside it; created with mode 0700 when missing. A path outside is `*DEKKeyDirOutsideDataDirError`; a directory that cannot be created is `*DEKKeyDirError`. |

The KEK a new version is wrapped under is the composer's choice too.
`node.WithDEKProviderID(id)` and `node.WithDEKKeyRef(fn)` forward to
`server.WithDEKProviderID` and `server.WithDEKKeyRef`, which
`ResolveCryptoOptions` surfaces as `CryptoOptions.DEKProviderID` and
`DEKKeyRef`; `sdk/go/node` copies both into `lifecycle.Infra` in the
standalone and the clustered boot paths, and `buildDEKService` passes them to
the keyring as `dek.WithProviderID` and `dek.WithKeyRef`. The provider ID
must name a provider the key-wrap registry holds (a composer's own, through
`WithKeyWrapRegistry` or `WithKeyWrapProvider`, or the built-in
`"software"`), and `fn` maps a tenant ID to a reference that provider
resolves. Unset, the keyring keeps its defaults: the `"software"` provider and
the tenant ID as the reference. Existing versions keep the provider and
reference they were wrapped under; only a new version (first use, `Rotate`)
takes the configured ones. An injected `DEKProvider` holds its own keys and
ignores both, as it ignores the key directory. `qrdbd` has no flag for
either and keeps the defaults.

### The engine seam: `dek.Provider`

`service.NewDEKService` takes a `dek.Provider`, not a `*dek.Keyring`. The
interface is `Status`, `Rotate`, `Retire`, `Encrypt`, `Decrypt` and `Rewrap`,
each acting on the tenant it is given, and carries operations only: no method
takes or returns a key. `dek.NamedProvider` is the optional second interface
on the same value: `CreateKey`, `KeyStatus`, `ListKeys`, `RotateKey`,
`DisableKey`, `DestroyKey`, `EncryptKey` and `DecryptKey`. The service sends
every named-key call to it; a provider without the interface is answered with
`*dek.UnsupportedError`. `dek.KeyRewrapper` is the optional third, with the one
method `RewrapKey`, and is answered the same way when absent. `dek.Keyring` is
the software default and satisfies all three (compile-time asserted).

A composer replaces the engine outright with `server.WithDEKProvider(p)` or
`node.WithDEKProvider(p)`. `server.ResolveCryptoOptions` carries it into
`lifecycle.Infra.DEKProvider`, and `BuildServices` uses it in place of the
keyring it would otherwise build. `sdk/go/node` forwards it in the standalone
and the clustered boot paths; `qrdbd` injects none and serves the keyring.
`lifecycle.Node.Stop` closes the DEK service, and `DEKService.Close` closes the
provider when it implements `io.Closer`, an injected one included.
Tenant scoping stays in `service.DEKService`, above the seam, so a provider
sees only a tenant the service already resolved.

This seam is **distinct** from `keywrap.Provider`. Keywrap wraps a key a
`Keyring` holds, and an embedder that keeps the software keyring still registers
a hardware KEK through it. `dek.Provider` is for a device that holds the tenant
keys itself and runs the AEAD, the rotation and the retirement. `dektest.Device`
(`pkg/dek/dektest`) is the fake: it keeps its keys behind the interface and
counts operations, which is what the tests assert to show no key bytes cross
the seam. See [extension-seams](../release/extension-seams.md).

#### Writing a provider

An embedder writes its provider from the names of `sdk/go` and imports nothing
of `pkg/` (`sdk/go/types_dek.go`; each name is an alias of the `pkg/dek` type):

| To | Use |
|---|---|
| Serve the default keyring (required) | `sdk.DEKProvider` |
| Serve named keys (optional) | `sdk.DEKNamedProvider`, on the same value |
| Wrap a key version again (optional) | `sdk.DEKKeyRewrapper`, on the same value |
| Return results | `sdk.DEKStatus`, `DEKVersionInfo`, `DEKSealed`, `DEKOpened`, `DEKRewrapped`, `DEKKeyInfo` |

Without an optional half, its calls are answered with
`*sdk.DEKUnsupportedError`. Pass the provider to `node.WithDEKProvider`:

```go
var p sdk.DEKProvider = openDevice() // the embedder's own type
n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithDEKProvider(p))
```

A provider returns a refusal as a pointer to one of these types. The embedded
client hands it to the caller unchanged, so `errors.As` matches it by the same
name; the other transports send its class (see [Error classes](#error-classes)).

| Return | When |
|---|---|
| `DEKInvalidInputError` | an argument is missing or malformed |
| `DEKMalformedCiphertextError` | the input is not one of the provider's ciphertexts |
| `DEKAuthenticationFailedError` | the ciphertext does not authenticate; do not say why |
| `DEKUnknownVersionError` | the key never had that version |
| `DEKVersionRetiredError` | that version's key was destroyed |
| `DEKRetireCurrentVersionError` | a retire names the current version |
| `DEKConcurrentUpdateError` | a change lost to another writer and changed nothing |
| `DEKUnknownKeyError` | the tenant has no key of that name |
| `DEKKeyExistsError` | a create names a taken name, a destroyed key's too |
| `DEKKeyDisabledError` | an encrypt, a decrypt or a rotate names a disabled key |
| `DEKKeyDestroyedError` | the named key's material was destroyed |
| `DEKUnsupportedError` | the device cannot do the operation |

The comments on the three interfaces in `pkg/dek/provider.go` state what every
implementation preserves. `sdk/go/node/dekprovider` is a complete provider
written this way, run against an embedded node.

## The stored record

Key `__sys:dek/keyring` inside the tenant's resolved store. JSON (format
2 — a version's key is wrapped, never plaintext):

```json
{"format":2,"current":3,"versions":[
  {"version":1,"created_at":"...","retired_at":"..."},
  {"version":2,"wrapped_key":"<base64>","provider_id":"software","key_ref":"acme","created_at":"..."},
  {"version":3,"wrapped_key":"<base64>","provider_id":"software","key_ref":"acme","created_at":"..."}]}
```

A retired version keeps its number and timestamps and loses its wrapped
key, provider ID and key reference. On read, a record whose format is
unknown, which has no versions, or whose current version has no usable
wrapped key (missing wrapped bytes, provider ID or key reference) is
refused as `ErrCorruptKeyring` rather than used. A record in format 1
(a plaintext key per version) is refused
as `ErrLegacyKeyringFormat` instead, checked before the generic corruption
check so the refusal names the real reason; see
[architecture.md](architecture.md#key-wrapping).

A named key is the same record at `__sys:dek/keys/<name>`, with `name` and,
once set, `disabled_at` and `destroyed_at`; see
[architecture.md](architecture.md#named-keys).

## Concurrency

Every mutation is read–modify–write with **compare-and-swap** on the record
(`PutIfAbsent` to create). The resolved store must implement
`kvstore.AtomicKVStore`; one that does not is refused (`ErrKeyringUnavailable`
wrapping `*AtomicStoreRequiredError`) rather than raced. A lost CAS retries, up
to 16 attempts; every round has a winner, so the limit is only reached under
sustained contention (`ErrConcurrentUpdate`).

The keyring holds no keys between calls: each operation reads the record,
applies the key and wipes the decoded key bytes. That keeps every node
consistent with the replicated record at the cost of one store read per call.

A new version's key is generated straight into a protected-memory buffer
(go-enclave, via `pkg/secure`) and handed to the provider's `Wrap` from that
same buffer, which is destroyed when the wrap returns: the key is never copied
to the Go heap on the way. A `keywrap.Provider` receives the key as a `[]byte` over protected pages; it must not
retain it past the call. The buffer's borrow is held across `Wrap`, and a
provider — a hardware or KMS one especially — may allocate, open and destroy
protected memory of its own inside it: every go-enclave object carries its
own lock, and the only nesting that deadlocks, reentering the key's own
buffer, is out of the provider's reach because it never holds that buffer. A
failure to allocate the buffer is `ErrCrypto`, as a failure to read entropy
is.

## Error classes

Every keyring error except `*dek.StoreError` matches exactly one sentinel under
`errors.Is`; `pkg/api/errclass` classifies it once (`table.go`), and each
transport renders that class. `*dek.StoreError` reports a failed store read,
write or listing; it matches no sentinel and is classified by the cause it
wraps.

| Sentinel | gRPC / QUIC / MCP | REST |
|---|---|---|
| `ErrInvalidInput` | `InvalidArgument` | 400 |
| `ErrCrossTenant` | `PermissionDenied` | 403 |
| `ErrMalformedCiphertext` | `InvalidArgument` | 400 |
| `ErrAuthenticationFailed` | `InvalidArgument` | 400 |
| `ErrUnknownVersion` | `NotFound` | 404 |
| `ErrVersionRetired` | `FailedPrecondition` | 409 |
| `ErrRetireCurrentVersion` | `FailedPrecondition` | 409 |
| `ErrKeyringUnavailable` | `Unavailable` | 503 |
| `ErrCorruptKeyring` | `DataLoss` | 500 |
| `ErrConcurrentUpdate` | `Aborted` | 409 |
| `ErrCrypto` | `Internal` | 500 |
| `ErrLegacyKeyringFormat` | `DataLoss` | 500 |
| `ErrKeyDirNotConfigured` | `Unimplemented` | 501 |
| `ErrKeyWrapFailed` | `InvalidArgument` | 400 |
| `ErrUnknownKey` | `NotFound` | 404 |
| `ErrKeyExists` | `AlreadyExists` | 409 |
| `ErrKeyDisabled` | `FailedPrecondition` | 409 |
| `ErrKeyDestroyed` | `FailedPrecondition` | 409 |
| `ErrUnsupported` | `Unimplemented` | 501 |

`ErrAuthenticationFailed` deliberately does not say whether the cause was
tampering, a different AAD or another tenant's ciphertext; saying which would
be an oracle. `ErrKeyWrapFailed` holds the identical discipline one layer
down, at the KEK: an unregistered provider ID, a bad key reference and a
KEK authentication failure are one answer. `ErrKeyDirNotConfigured` is
different in kind — a SERVER capability gap (no `--dek-key-dir`/
`dek.WithKeyDir` ever configured), never a caller-supplied value the
request could fix — so it is never folded into `ErrKeyWrapFailed`, the
same split `*service.BackupKeyDirNotConfiguredError` holds for backup.

## Permissions

Declared on the gRPC method option and registered for every transport:

| Permission | Scope | Duty | Built-in roles |
|---|---|---|---|
| `dek:encrypt` | self | crypto-use | Operator, User |
| `dek:decrypt` | self | crypto-use | Operator, User |
| `dek:rewrap` | self | crypto-use | Admin, Operator |
| `dek:rotate` | self | — | Admin |
| `dek:retire` | self | — | Admin |
| `dek:status` | self | — | Admin, Operator |
| `dek:create` | self | — | Admin |
| `dek:list` | self | — | Admin, Operator |
| `dek:disable` | self | — | Admin |
| `dek:destroy` | self | — | Admin |
| `dek:rewrap-key` | self | — | Admin |

The crypto-use verbs are on the Security Officer deny-list (`dek:rewrap` by
resource, the other two by verb).

## Teardown

There is no DEK-shred step. The fence makes the tenant unresolvable, so the
keyring is unusable from that point; the barrier destroy makes an isolated
tenant's record undecryptable; the teardown deletes it. A prefix tenant's
keyring is under `<tenant>/`, which `service.TenantKeyPrefixes` covers; an
isolated tenant's keyring, like its identity records, is in its home store,
which is retired with the tenant before its barrier is destroyed.

## Tests

**Integration target:** `make integration-test-tenant-dek` (no Docker; selection in `test/integration/features.mk`). It runs the keyring CLI suite per protocol and the REST cluster-replication and restart-survival suites. Per-transport accounting is the `tenant-dek` row of `test/integration/COVERAGE.md`.

| Property | Where |
|---|---|
| Versions survive a restart | `pkg/dek` (new keyring over the same stores); `test/integration/dek_test.go` (durable node restarted) |
| Rotation keeps old data decryptable | `pkg/dek`, every transport's round-trip test, both integration suites |
| Rewrap | `pkg/dek`, every transport, both integration suites |
| Cross-tenant refusal | `pkg/service`, every transport, both integration suites |
| Retiring the current version refused | `pkg/dek`, every transport, both integration suites |
| Mismatched AAD fails | `pkg/dek`, every transport, both integration suites |
| Every node of a 3-node cluster decrypts | `test/integration/dek_test.go` |
| Barrier wrapping, sealed refusal, reclaim on delete | `pkg/server/lifecycle/dek_test.go` |
| Concurrent rotations lose no version | `pkg/dek` |
| Named keys are separate from each other and from the default keyring | `pkg/dek` |
| Named-key create and list are tenant scoped; a provider without named keys is refused | `pkg/service` |
| Every version's key is wrapped (never plaintext) under the configured provider/key reference, default and configured | `pkg/dek` |
| A format-1 record (plaintext key per version) is refused, not migrated | `pkg/dek` |
| The built-in "software" provider with no key directory configured refuses minting a key | `pkg/dek` |
| A go-xkms-shaped hardware/cloud-KMS provider double round-trips through the SAME registry seam backup uses | `pkg/dek` |
| Backup and the DEK keyring share one injected key-wrap registry/provider with no collision | `pkg/server/lifecycle` |
| Real `qrdbd` processes mint and unwrap DEK versions through the built-in "software" provider, including across a restart | `test/integration/dek_test.go` |
