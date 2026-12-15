# What go-qrdb's side of the object-storage provider seam still lacks

> **Status: DECIDED — every question answered by the owner** · Scope: go-qrdb
> Last verified: 2026-12-09
> SPEC row `object-storage-provider-seam`. This record lists what go-qrdb's
> storage API offers the consumer and lays each missing piece out as a
> question with options and a recommendation. Plan #1863
> ([../plans/1863.md](../plans/1863.md)) built on the recommended default of
> each question (marked **Built on** below). The owner answered every
> question (marked **Answered** below); no question is open. Sources, as the
> Tenant relayed them:
>
> - Q1 and Q3: owner ruling 1835 (Tenant, 2026-12-09 14:20Z).
> - Q4-Q8 as this record recommends: owner ruling 1888, item QR-8a (Tenant,
>   2026-12-09 14:25Z).
> - Q2, one provider per node for this row: owner ruling 1888, item QR-8b
>   (Tenant, 2026-12-09 14:25Z).
> - Q9, go-qrdb's key-value store: owner ruling 1888, item QR-8c (Tenant,
>   2026-12-09 14:25Z).

## Problem

The object-storage provider is split three ways:
go-quicbaas is the consumer and configures the provider per go-objstore
backend; go-objstore supplies the backends; go-qrdb's storage API is the seam,
and go-qrdb designs no backend of its own. Projects above go-quicbaas reach the
provider only through the go-quicbaas SDK, and go-qrdb never imports
go-quicbaas.

The seam is the `objstore` engine
([../storage-engines/architecture.md](../storage-engines/architecture.md)),
reached by a consumer through `sdk/go/storage` only:
`NewObjStoreStorage(provider, settings, opts...)` (`objstore.New`) opens a
`storage.Storage` on one go-objstore backend, `ObjStoreProviders` lists the
providers the binary opens and `CheckObjStoreProvider` makes the open's
refusals without opening anything. The node opens its own store differently:
`lifecycle.NewLocalStorage` (`pkg/server/lifecycle/local.go`) builds the
Pebble composition over one go-objstore backend through `objstore.OpenStore`
(`objstore_lsm.go`), from the node's one `storage.objstore` section, and
`qrdbd start` checks that section and `backup.destination` with
`lifecycle.CheckObjstoreConfig` while the configuration loads. `New`,
`OpenStore` and `CheckProvider` share one `preflight`, so a load-time refusal
and an open-time refusal are the same typed error.

Every option below builds against the lower releases already in `go.mod`
(go-objstore v0.9.2-alpha, go-enclave v0.12.0-alpha). No option needs an API a
lower project lacks; where an option rests on a go-objstore API, the API is
named.

The credential is out of scope: it is row `object-storage-credential-handle`
(issues #1143, #1566, #1599, #1600; PR #1404 held for the owner). The seam
hands the backend file references only (`WithObjStoreCredentialFiles`); the
check reads paths, never file content. This record names where a question
touches it and decides nothing about it.

## Gap table

What the consumer needs to configure a provider per backend, and whether
go-qrdb's storage API offers it, checked against the code on 2026-12-07.

| # | Operation the consumer needs | Offered today? | Where (file, symbol) |
|---|---|---|---|
| 1 | Name the go-objstore backend to open | Yes | `pkg/storage/objstore/objstore.go` `New(provider, …)` (SDK `NewObjStoreStorage`); `open.go` `OpenStore` for the node's Pebble composition; `register.go` `resolveProvider` |
| 2 | Pass the backend's non-secret settings (bucket, region, endpoint, path) | Yes, per call | `New(…, settings map[string]string, …)`; the node fills it in `lifecycle.resolveObjstoreSettings` |
| 3 | Refuse a credential carried in settings | Yes | `pkg/storage/objstore/credentials.go` `RejectCredentialSettings` (go-objstore `common.RejectCredentialSettings`); also from `CheckProvider` and at configuration load |
| 4 | Hand the backend its credential | Files only | `credentials.go` `WithCredentialFiles`, `CredentialFiles`; a handle-level route is row `object-storage-credential-handle` (#1143, #1566, #1599, #1600; PR #1404), not this record |
| 5 | Register a backend go-objstore does not ship | Yes, in process | `register.go` `RegisterProvider(name, ProviderCredentials, objfactory.StorageCreator)` |
| 6 | Ask which providers this binary can open | Yes | `pkg/storage/objstore/providers.go` `Providers` (SDK `ObjStoreProviders`): go-objstore `factory.ListStorageBackends` joined with `registeredProviders`, archive tiers left out (Q3 A) |
| 7 | Read back which provider an open engine runs on | Yes | `objstore.go` `(*Engine).Provider` |
| 8 | Reach the seam from the consumer's process | Yes, in process | `sdk/go/storage` (`ObjStoreProviders`, `CheckObjStoreProvider`, `NewObjStoreStorage`, `RegisterObjStoreProvider`), which imports no go-objstore package; no wire operation carries a provider choice (Q1 A) |
| 9 | Choose a provider per database or tenant, several backends on one node | **No** | one `storage.objstore` section per node (`lifecycle.NewLocalStorage`); `pkg/volume` providers are path-shaped (`Volume.Root`) (Q2) |
| 10 | Spread a store across several backends (a pool) | **No** | go-objstore `pool.Manager` is not used (Q4) |
| 11 | Open an archive-only backend (Glacier, Azure Archive) | **No**, refused | one typed refusal, `ArchiveTierUnsupportedError` (SDK `ObjStoreArchiveTierUnsupportedError`), from `New`, `OpenStore`, `CheckProvider` and at configuration load; `RegisterProvider` refuses archiver names (Q5 A) |
| 12 | Create or delete the bucket a backend writes to | **No** | go-objstore `factory.NewBucketManager` is not used (Q6) |
| 13 | Change settings or credential on an open engine | **No** | settings are fixed at `New` (Q7) |

## Questions

### Q1. How does go-quicbaas reach the seam?

- **A. In process.** go-quicbaas imports `pkg/storage/objstore` and calls
  `New` and `RegisterProvider`, as go-xkms already imports `pkg/storage`.
  Dependency: none.
- **B. Over the wire.** A go-qrdb admin operation (and SDK call) carries the
  provider name, settings and a credential reference to a running node.
  Dependency: none from a lower project; needs a wire credential route, which
  is row `object-storage-credential-handle`'s open question.
- **C. Both.** A first, B later.

**Recommendation: A.** It is what exists, it is the pattern go-xkms already
follows (so `pkg/storage/objstore` becomes a cross-repo contract like
`storage.Storage`), and it puts no credential on any wire. B cannot be decided
before #1404 is ruled.

**Built on:** A (plan #1863): the consumer's reach is `sdk/go/storage`.

**Answered (owner, ruling 1835): A, in process.** go-quicbaas reaches the seam
through `sdk/go/storage`; no wire operation carries a provider choice.

### Q2. Provider per database instead of per node

- **A. Keep one provider per node.** go-quicbaas runs one node set per
  backend. Dependency: none.
- **B. Object-storage volume provider.** A `pkg/volume` provider named
  `objstore` whose pool record carries the go-objstore provider name, the
  non-secret settings and credential file references; a database placed on
  that pool gets an objstore engine. `volume.Volume` is a directory today
  (`Root()`), so this needs a non-path variant (a volume that yields a
  `storage.Storage` instead of a root). Dependency: go-objstore v0.9.2-alpha
  `factory.NewStorage` (already used).
- **C. Per-database storage option.** Database create takes the provider and
  settings directly. Dependency: go-objstore v0.9.2-alpha
  `factory.NewStorage`.

**Recommendation: B.** "Where a tenant's store lives" is already the volume
pool's job, and a pool registration is already a privileged operation, which
is the right gate for naming a backend and its credential files. C puts
backend settings into every database record and spreads the credential
reference across the catalog. A does not meet "configures the provider per
backend" on a shared node.

**Built on:** A for plan #1863 (one provider per node section).

**Answered (owner, ruling 1888, QR-8b (a)): A, one storage provider per node
for this row.** A provider per database or tenant (B or C) is not part of this
row; it belongs to row `object-storage-provider` (#1862).

### Q3. Provider discovery

- **A. `objstore.Providers()`** returns the providers this binary can open:
  the go-objstore backends compiled in under build tags plus the names
  registered through `RegisterProvider`. Dependency: go-objstore v0.9.2-alpha
  `factory.ListStorageBackends`.
- **B. None in go-qrdb.** The consumer calls go-objstore's
  `factory.ListStorageBackends` itself. Dependency: same API, called by the
  consumer.

**Recommendation: A.** B misses every provider registered through
`RegisterProvider`, which lives only in go-qrdb's registry, and couples the
consumer to go-objstore directly when the ruling puts go-qrdb's API between
them.

**Built on:** A (plan #1863, `objstore.Providers`, SDK `ObjStoreProviders`).

**Answered (owner, ruling 1835): A, `objstore.Providers()`** (SDK
`ObjStoreProviders`): the go-objstore backends compiled in plus the names
registered through `RegisterProvider`.

### Q4. Pools of backends

- **A. No pool at the seam.** One engine, one backend; placement across
  backends is the consumer's. Dependency: none.
- **B. Engine over a go-objstore pool.** `New` accepts a `pool.Manager` and
  pool name and opens on the candidate `Pick` returns. Dependency:
  go-objstore v0.9.2-alpha `pool.Manager`, `pool.Strategy`.
- **C. go-qrdb volume pool maps to a go-objstore pool** (on top of Q2 B).
  Dependency: go-objstore v0.9.2-alpha `pool.Manager`.

**Recommendation: A.** An engine's data must stay on one backend for its
life; a `Pick` per open can place the same database on another candidate and
lose it unless a hint pins it, and pinning makes the pool a one-entry map.
Placement across backends belongs to the consumer that owns the accounts.

**Built on:** A (plan #1863): no pool at the seam.

**Answered (owner, ruling 1888, QR-8a): A, no backend pools at this layer.**

### Q5. Archive-only backends

- **A. Refuse them** (today): an engine needs read-write, low-latency objects.
  Dependency: none.
- **B. A separate archiver seam** for exports and snapshots, through
  go-objstore `factory.NewArchiver`. Dependency: go-objstore v0.9.2-alpha
  `factory.NewArchiver`, `common.Archiver`.

**Recommendation: A for this row.** An archive tier is a backup destination,
not a store; if the owner wants it, it is its own row, not part of the
provider seam.

**Built on:** A (plan #1863): one typed refusal at load and at open.

**Answered (owner, ruling 1888, QR-8a): A, archive-only tiers are refused.**

### Q6. Bucket lifecycle

- **A. The consumer provisions the bucket** out of band, with its own account,
  before it hands go-qrdb the settings. Dependency: none.
- **B. The seam creates and deletes buckets** through go-objstore
  `factory.NewBucketManager`. Dependency: go-objstore v0.9.2-alpha
  `factory.NewBucketManager`, `common.BucketManager`.

**Recommendation: A.** go-qrdb designs no backend, and bucket
creation is account administration at the provider, which the consumer owns.
B also needs a credential with bucket-admin rights inside go-qrdb.

**Built on:** A (plan #1863): the consumer provisions the bucket.

**Answered (owner, ruling 1888, QR-8a): A, the consumer creates the bucket.**

### Q7. Changing settings or the credential on an open engine

- **A. No live change.** The consumer closes the engine and opens a new one
  with `New` (the database reopens). Dependency: none.
- **B. `(*Engine).Reconfigure(settings, …)`** swaps the go-objstore storage
  under a lock. Dependency: go-objstore v0.9.2-alpha `factory.NewStorage`.

**Recommendation: A.** go-objstore backends keep no credential handle
(`common.Credentials`), so a rotation builds a new backend either way; B adds
a concurrency surface on every read and write for a rare operation. How a
rotated credential reaches go-qrdb is row `object-storage-credential-handle`'s
question.

**Built on:** A (plan #1863): close and reopen.

**Answered (owner, ruling 1888, QR-8a): A, settings change by reopening.**

### Q8. The creator type `RegisterObjStoreProvider` takes

`RegisterObjStoreProvider` takes go-objstore's `factory.StorageCreator`, so a
consumer that registers a provider imports go-objstore.

- **A. Leave it.** A new backend belongs in go-objstore (ruling 228(3)) and
  go-quicbaas registers none. Dependency: none.
- **B. A go-qrdb-owned creator type in the SDK.** Dependency: none; go-qrdb
  then defines a backend interface.

**Recommendation: A.** B makes go-qrdb define a backend interface, which the
ruling excludes.

**Built on:** A (plan #1863).

**Answered (owner, ruling 1888, QR-8a): A, providers register with
go-objstore's own `factory.StorageCreator` type.**

### Q9. What the consumer's open returns

go-quicbaas's backup code is blob-shaped (go-objstore `common.Storage`);
`NewObjStoreStorage` returns the key-value `storage.Storage`, and row
`object-storage-lsm` plans to stop exporting the flat engine behind it.

- **A. `sdk/go` `Storage` from `NewObjStoreStorage`**, and
  `object-storage-lsm` keeps an SDK opener that returns `Storage` on a named
  provider. Dependency: none.
- **B. Re-export `OpenStore` and go-objstore's blob interface.** Dependency:
  go-objstore v0.9.2-alpha `common.Storage`.
- **C. A go-qrdb-owned blob interface.** Dependency: none.

**Recommendation: A.** B gives the consumer go-objstore types; C is a storage
API of go-qrdb's own design.

**Built on:** A (plan #1863); the constraint on row `object-storage-lsm` is in
[../storage-engines/architecture.md](../storage-engines/architecture.md).

**Answered (owner, ruling 1888, QR-8c): A, go-qrdb's key-value store**
(`storage.Storage` from `NewObjStoreStorage`).

## Answer summary

Ruling 1835 reached the coordinator from the Tenant on 2026-12-09 at 14:20Z,
ruling 1888 on 2026-12-09 at 14:25Z.

| Q | Recommendation | Built on (plan #1863) | Answer (owner) | Lower-project dependency |
|---|---|---|---|---|
| Q1 reach | A, in process | A | A (ruling 1835; Tenant, 2026-12-09 14:20Z) | none |
| Q2 per database | B, object-storage volume provider | A (one per node section) | A, one provider per node for this row (ruling 1888, QR-8b; Tenant, 2026-12-09 14:25Z) | none |
| Q3 discovery | A, `objstore.Providers()` | A | A (ruling 1835; Tenant, 2026-12-09 14:20Z) | go-objstore v0.9.2-alpha `factory.ListStorageBackends` |
| Q4 pools | A, none at the seam | A | A (ruling 1888, QR-8a; Tenant, 2026-12-09 14:25Z) | none |
| Q5 archive | A, refuse | A | A (ruling 1888, QR-8a; Tenant, 2026-12-09 14:25Z) | none |
| Q6 buckets | A, consumer provisions | A | A (ruling 1888, QR-8a; Tenant, 2026-12-09 14:25Z) | none |
| Q7 live change | A, reopen | A | A (ruling 1888, QR-8a; Tenant, 2026-12-09 14:25Z) | none |
| Q8 creator type | A, go-objstore `StorageCreator` | A | A (ruling 1888, QR-8a; Tenant, 2026-12-09 14:25Z) | none |
| Q9 open returns | A, `Storage` from `NewObjStoreStorage` | A | A, key-value store (ruling 1888, QR-8c; Tenant, 2026-12-09 14:25Z) | none |
