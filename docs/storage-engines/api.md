# Storage Engines — API

> **Status: NORMATIVE for shipped behaviour; ADOPTED, not yet
> built, for the "Target design" note below.** · Scope: go-qrdb · Last verified: 2026-10-27

## Storage engines

**No wire API.** `pkg/storage.Storage` is an in-process interface, not a
capability. Every data-plane operation in every other feature is served *over*
an engine; none of them expose the engine itself.

What is observable over the wire is a database's configured backend, through
[../databases/api.md](../databases/api.md): `DatabaseInfo.Backend`
(`pebble | memory | file | raft`) and `DatabaseInfo.DataDir`. A per-database
`objstore` backend opens a store of its own in the node's configured bucket,
under a prefix of its own. A prefix- or barrier-isolated tenant, the system
tenant included, may create one. It is refused with
`database.BackendIsolationConflictError` for a volume- or raft-isolated
tenant, and with `database.ObjstoreOpenerRequiredError` by an embedder that
supplies no object-storage opener. A database with its own
`objstore` block instead opens the objstore engine from the database's own
`objstore` settings (`provider`, `settings`, `key_file`, `secret_file`):
`openStorage` calls the backend factory's object-storage opener,
`objstoredb.Open` (`pkg/database/objstoredb`), which calls `objstore.New`
with `objstore.WithCredentialFiles`, so each open (the create, the reopen at
start, the drop's reclaim reopen) reads the block's `key_file` and
`secret_file` into go-enclave handles, hands them to the provider and destroys
them before it returns; go-qrdb never holds a plaintext copy. An open that
fails returns `database.StorageCreateError` wrapping the objstore error
(`objstore.CredentialFileError` naming the file,
`objstore.ErrCredentialKeyWithoutSecret`, `objstore.CredentialIgnoredError`
for a reference the provider does not read, `objstore.UnsupportedProviderError`),
the provider's creator is not run, and no catalog record or data directory is
left; no error carries a credential value.
`pkg/database` does not link the engine: the opener and the settings
validator are wired with
`database.NewEmbeddedBackendFactory(database.WithObjectStorage(objstoredb.Open), database.WithObjectStorageValidator(objstoredb.ValidateSettings), database.WithObjectStorageNamespace(objstoredb.Namespace), database.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld))`
(`objstoredb.NewBackendFactory`), which `qrdbd` and the server lifecycle do.
`objstoredb.Open` opens each database as the owner of its provider namespace
(`objstore.WithOwner`), so a second database on the same bucket or path fails
with `database.StorageCreateError` wrapping `objstore.NamespaceOwnedError`,
and a database created on a namespace that holds data with no owner marker
fails with `database.StorageCreateError` wrapping
`objstore.UnownedNamespaceError` (`Provider`, `Objects`); that refusal writes
nothing to the namespace and leaves no catalog record.
The namespacer, `objstoredb.Namespace`, returns `objstore.NamespaceKey` of a
database's provider and settings; the manager uses it to tell whether a name
dropped and re-created holds the dropped incarnation's namespace, and without
it (a lean embedder, or a Go SDK node without
`node.WithObjectStorageNamespace(objstoredb.Namespace)`) such a release stays
pending rather than guessed.
The owner-marker check, `objstoredb.OwnerMarkerHeld`, tells the release of a
dropped database whether its namespace still holds that database's owner
marker; without it (a lean embedder, or a Go SDK node without
`node.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld)`) the release
fails with `database.ErrObjectStorageMarkerCheckUnknown` on every drop and
retry, so the owner marker, the release entry and the namespace claim stay and
the name cannot be created again on that namespace.
`Manager.Create` runs the validator on a database's `objstore` block, whatever
its backend, before the catalog write, so an inline credential
(`database.ObjstoreCredentialSettingError`) never reaches the replicated
catalog record. A lean embedder — `pkg/database` or the Go SDK node without
the seam — refuses such a database, and any `objstore` block, with
`database.ObjectStorageNotWiredError`; a Go SDK standalone node serves it
when built with `node.WithObjectStorage(objstoredb.Open)` and
`node.WithObjectStorageValidator(objstoredb.ValidateSettings)`, and releases
it on drop with `node.WithObjectStorageNamespace(objstoredb.Namespace)` and
`node.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld)`. A node running under the seal
refuses such a database at create (`database.SealedNodeBackendError`),
opener or not: the barrier never reaches that provider's objects (a
database with no `objstore` block is served from the node's provider, sealed
under the node barrier for the system tenant and under the tenant's key for
any other tenant). `objstore`
also serves as the standalone node's `storage.backend`.

### Optional `GuardedStorage`

Beside `Storage`, `pkg/storage` declares an optional interface (re-exported as
`GuardedStorage` in the SDK) that a backend implements to offer an atomic
compare-and-swap on raw bytes:

```go
CompareAndSwap(ctx context.Context, key, expected, next []byte) (swapped bool, err error)
```

Memory, File, Pebble and ObjStore all implement it; discover it by type
assertion, as for `Syncer`. `Storage` itself is unchanged. A swap replaces the
value only when it still equals `expected`; a mismatch or an absent key is
`false` with a nil error (an absent key is never created); an error means the
outcome is unknown. The compare and the write happen under one lock that `Set`,
`Delete` and batch commits also respect, so a concurrent writer cannot land
between them. On the File engine that is the cross-process write lock, so the
guarantee holds across processes sharing the directory. Memory, Pebble and
ObjStore hold an in-process lock only; across processes sharing an ObjStore
bucket the guarantee does not hold.

An embedder opening the objstore engine passes its provider credential by
file reference, never by value, through the SDK (`sdkstorage` is
`github.com/jeremyhahn/go-qrdb/sdk/go/storage`):

```go
e, err := sdkstorage.NewObjStoreStorage("s3", map[string]string{"bucket": "my-bucket"},
	sdkstorage.WithObjStoreCredentialFiles(sdkstorage.ObjStoreCredentialFiles{
		KeyFile:    "<install-dir>/secrets/objstore-access-key",
		SecretFile: "<install-dir>/secrets/objstore-secret-key",
	}))
```

`New` reads each file into a go-enclave handle (`secure.ReadFileHandle`),
hands the handles to go-objstore as a `common.Credentials` and destroys them
before it returns. A credential in `settings` is refused with an
`*objstore.CredentialSettingError` before any provider, shipped or
registered, sees the settings; a file it cannot use with
`*objstore.CredentialFileError` naming the file; neither carries the value.
`objstore.RejectCredentialSettings(settings)` applies the same refusal before
any open, returning an `*objstore.CredentialSettingError` that names the
setting, never its value, and unwraps to go-objstore's error; `qrdbd start`
calls it at load, so nothing outside the storage seam imports go-objstore.

An embedder that registers a provider of its own declares which credentials
it reads, so `New` delivers a configured reference to it rather than refusing
the reference as ignored:

```go
err := sdkstorage.RegisterObjStoreProvider("my-provider",
	sdkstorage.ObjStoreProviderCredentials{Key: true, Secret: true}, creator)
```

`creator` is a go-objstore `factory.StorageCreator`. A name go-objstore ships,
as a storage provider or an archiver (`s3`, `azure`, `gcs`, `glacier`,
`azurearchive`, `local`, `memory`), whether or not its build tag is set, or
an earlier registration holds is refused with an `*objstore.ProviderRegisteredError`; an empty name or a nil
creator with `objstore.ErrInvalidProviderRegistration`. `RegisterProvider` is
safe to call concurrently with itself and with `New`: the provider is kept in
the storage seam's own synchronized registry, never written into go-objstore's
factory, whose registry is an unsynchronized map. `pkg/storage/objstore/objstoretest`
registers an in-memory provider this way that reads both credentials and
records what each open received, so a test outside the seam drives a
credential reference end to end without importing go-objstore.

The SDK names each piece after the package it aliases, with the `ObjStore`
prefix the root already uses: `ObjStoreOption`, `ObjStoreCredentialFiles`,
`WithObjStoreCredentialFiles`, `ObjStoreCredential` (`ObjStoreCredentialKey`,
`ObjStoreCredentialSecret`), `ErrObjStoreCredentialKeyWithoutSecret`,
`ObjStoreCredentialFileError`, `ObjStoreCredentialIgnoredError`,
`ObjStoreCredentialUnavailableError`, `ObjStoreCredentialSettingError`,
`RejectObjStoreCredentialSettings`, `RegisterObjStoreProvider`,
`ObjStoreProviderCredentials`, `ObjStoreProviderRegisteredError` and
`ErrInvalidObjStoreProviderRegistration` are the `objstore` names above, so an
embedder never imports `pkg/storage/objstore`.

Four more names make the provider seam a consumer can drive without opening
anything first:

- `ObjStoreProviders() []ObjStoreProviderInfo` lists the providers this binary
  opens, sorted by name: the go-objstore backends its build tags compile in
  (the archive tiers left out) and every `RegisterObjStoreProvider`
  registration. `ObjStoreProviderInfo` carries `Name`, `Credentials` (the
  `ObjStoreProviderCredentials` it reads) and `Registered`.
- `CheckObjStoreProvider(provider, settings, opts...)` makes the refusals
  `NewObjStoreStorage` makes before reading a credential file, in its order:
  empty provider, archive tier, inline credential, unknown provider
  (`ObjStoreUnsupportedProviderError`), a credential file the provider does
  not read (`ObjStoreCredentialIgnoredError`), a key file without a secret
  file. It reads no file and opens nothing; a nil answer does not say the
  files exist or the backend accepts the settings.
- `ObjStoreArchiveTierUnsupportedError` is the refusal of `glacier` and
  `azurearchive`, which cannot hold a store.

A consumer's sequence: list (`ObjStoreProviders`) and pick a provider; check
its configuration (`CheckObjStoreProvider`); open it
(`NewObjStoreStorage` with `WithObjStoreCredentialFiles`); read the provider
back from the engine (`Provider()`). `sdk/go/storage` imports no go-objstore
package, so these names are go-qrdb types only.

Two optional in-process seams sit beside `Storage`: `storage.Syncer` (flush on
demand) and `storage.Exclusive` (`Exclusive(fn func(storage.ReadWriter) error)
error`), implemented by the `file` engine. `Exclusive` runs `fn` holding the
engine's cross-process write lock, so a read-check-write cannot be interleaved
by any writer on the same directory in this process or another; `fn` writes
through the `ReadWriter` it is handed, never through the engine. Errors from
the lock are `*filelock.Error` (`pkg/util/filelock`); a closed engine returns
`*storage.ClosedError`.

## Volume pools

The volume pool surface is documented in
[../volume-pools/api.md](../volume-pools/api.md).

## The closed-store condition on the wire

The engine has no wire API, but the condition "this node closed its store under
your request" reaches a caller through whatever data-plane transport it used.
What crosses depends on the transport:

| Transport | What the caller receives |
|---|---|
| `embedded` | the value: `errors.Is(err, sdk.ErrStorageClosed)` holds, and `errors.As` reaches `*sdk.StorageClosedError` |
| `grpc`, `unix` | the classification: `codes.Unavailable`, on every RPC |
| `rest` | the classification: HTTP `503`, on every verb — `GET /kv/{key}`, `GET /kv` (list), `/kv/scan`, `PUT` (plain and lease), `DELETE`, `POST /batch` |
| `quic` | the classification: `StatusUnavailable`, on every frame |
| `mcp` | the classification: `UNAVAILABLE` (−32006), on every tool |

**Only `embedded` preserves the typed value**, because only `embedded` never
serializes it. The others carry a status code, which is what a wire can carry;
a remote caller reads the code and must not parse the message.

All four remote transports report the same retryable family — `503`,
`codes.Unavailable`, `StatusUnavailable`, `UNAVAILABLE` — so a client that
backs off and retries on one does it on all of them. See
[the API server's status mapping](../api-server/api.md#common-status-mapping)
for the whole table.

## At rest: what a caller can observe

At-rest encryption has no request of its own; the per-backend guarantee is in
[architecture.md](architecture.md#at-rest-encryption-one-mechanism-for-every-on-disk-backend).
Two things reach a caller:

- **A store whose barrier is sealed** answers every data-plane request with
  the barrier's sealed error: `503` on REST, `UNAVAILABLE` on gRPC, QUIC and
  MCP, and on `embedded` the value itself (`errors.Is(err, sdk.ErrSealed)`).
  It is the same answer for
  `pebble` and `file`; see
  [../barrier-seal/api.md](../barrier-seal/api.md).
- **The capability report's `unencryptedAtRest` list** (`unencrypted_at_rest`
  in the protobuf) names each store that keeps data outside the barrier while
  the seal is on. This feature currently produces no entry: `pebble`, `file`
  and a standalone `storage.backend: objstore` are all encrypted at rest, and
  a node under the seal refuses a database's `backend: objstore` with its own
  `objstore` block (`database.SealedNodeBackendError`) and seals a block-less
  one under the node barrier (the system tenant's) or its tenant's key (any
  other tenant's), so none is served outside the barrier.

## Error semantics

| Condition | Behavior |
|---|---|
| Any engine operation after `Close` | error matching `ErrStorageClosed`, never a panic |
| Any operation on an encrypted store while its barrier is sealed | the barrier's sealed error (`503` / `UNAVAILABLE`; `sdk.ErrSealed` on `embedded`) |

## Versioning

Not applicable — there are no versioned routes in this feature.

## Target design: what a caller would see

See [architecture.md](architecture.md#target-design-object-storage-lsm-segment-layout)
for the full design, work in progress under the SPEC row `object-storage-lsm`.
The wire surface does not change shape:

- The backend enum stays `objstore` — `DatabaseInfo.Backend` does not gain or
  rename a value. The LSM segment layout is an internal rebuild of what
  `backend: objstore` means, not a new caller-visible option.
- There is still no wire API for storage engines (this feature has none
  today, per "Storage engines" above), and this design does not add one.

Shipped: the capability report's `unencryptedAtRest` list no longer names a
standalone `objstore` store under the seal, because every remote object is
encrypted through the barrier (OS-4). Also shipped: a database's
`backend: objstore` opens instead of being refused (phase 2 of the design);
one with its own `objstore` block opens the one-object-per-key objstore engine
from its own provider, settings and credential files (a sealed node refuses
it, `database.SealedNodeBackendError`). What stays:

- **`raft.sm_storage`/`state_storage: objstore`** stays refused (see
  [engineering.md](engineering.md)'s error table). Lifting the Raft
  hot-apply-path refusal is OS-7, deferred to a gated phase 3, and is called
  out here so a reader of this API doc is not surprised by it later.
