# Storage Engines — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Exported surface

`pkg/storage`:

```go
type Reader interface {
	Get(key []byte) ([]byte, error)
	NewIterator(opts *IteratorOptions) Iterator
}

type Storage interface {
	Reader
	Set(key, value []byte) error
	Delete(key []byte) error
	DeleteRange(start, end []byte) error
	List(prefix []byte) ([][]byte, error)
	Exists(key []byte) (bool, error)
	Batch() Batch
	Snapshot() (Snapshot, error)
	Close() error
}
```

The closed-store vocabulary, shared by every backend:

```go
var ErrStorageClosed = &StorageError{Code: "storage_closed", ...}  // THE sentinel
type ClosedError struct{}                                          // unwraps to it
func IsClosed(err error) bool
func NewClosedBatch() Batch        // the Batch a closed engine hands out
func NewClosedIterator() Iterator  // the Iterator a closed engine hands out
```

Re-exported as `sdk.ErrStorageClosed`, `sdk.StorageClosedError` and
`sdk.IsStorageClosed`.

The handles, and the interfaces an engine may implement beside `Storage`
(discover them by type assertion):

| Name | What it is | Implemented by |
|---|---|---|
| `Batch` | a `Reader` that sees its own writes, committed all or nothing | all |
| `Iterator`, `IteratorOptions` | an ordered scan; `LowerBound`, `UpperBound`, `Reverse`, `OnlyKeys` | all |
| `Snapshot` | a `Reader` pinned at one point | all |
| `GuardedStorage` | `CompareAndSwap` on raw bytes | all |
| `Syncer` | `Sync`: flush on demand | `file`, `pebble` |
| `Exclusive`, `ReadWriter` | run a function under the engine's write lock | `file` |
| `PendingSettler` | `SettlePending`: finish a commit a failure left pending | `file`, `objstore` |
| `Reclaimer` | `Reclaim`: delete everything the store holds | `objstore` |

Helpers for an engine: `ValidateRange`, `PrefixEnd`, `NewBufferedBatch`,
`ApplyFunc`, `NewSliceIterator`. Other errors: `ErrKeyNotFound`,
`ErrEmptyKey`, `ErrInvalidPath`, `ErrInvalidRange`, and the types
`StorageError`, `OpError`, `KeyNotFoundError`, `BatchError`, `IteratorError`
and `SnapshotError`.

Implementations: `pkg/storage/file`, `pkg/storage/memory` (`NewStorage`),
`pkg/storage/pebble`, `pkg/storage/objstore`.

`pkg/storage/pebble`:

```go
func New(config *Config, opts ...Option) (*PebbleStorage, error)
func NewFromDB(db *pebble.DB, syncWrites bool, opts ...Option) *PebbleStorage
func DefaultConfig(dataDir string) *Config
func WithOpenHook(h OpenHook) Option   // extends the open; remotelsm uses it
```

Its errors are `ConfigError`, `FormatVersionError` and `SealedError`
(`ErrBarrierSealed`).

`pkg/storage/pebble/remotelsm` puts the SSTables on a remote store. It is a
package of its own so that `pkg/storage/pebble`, and a lean embedder with it,
does not import Pebble's `objstorage/remote`:

```go
func WithRemote(store remote.Storage, locator remote.Locator,
	strategy remote.CreateOnSharedStrategy) pebbleStorage.Option
type CreatorIDError struct{ ... }   // unusable or differing QRDB-CREATORID
```

`WithRemote` refuses a nil store, an empty locator, `CreateOnSharedNone` and a
`Config` with `DisableWAL` with a `*ConfigError`, before any file is created.
It has no effect on `NewFromDB`.

`pkg/storage/objstore`, the parts of the segment layout. Opening the provider
and building the remote are two steps, and only the first sees a credential:

```go
func OpenStore(provider string, settings map[string]string, opts ...Option) (Store, error)
func EnsureLSMFormat(ctx context.Context, store objcommon.Storage) error
func NewRemote(store objcommon.Storage, prefix string) (*Remote, error)
func NewCachedRemote(inner remote.Storage, dir string) (*CachedRemote, error)
func NewEncryptedRemote(inner remote.Storage, barrier ObjectBarrier) (*EncryptedRemote, error)
```

The caller owns the store `OpenStore` returns and releases it with
`CloseStore`. `DeletePrefix` deletes every object under a prefix;
`ClaimNamespace` claims a provider namespace for an owner without opening an
engine on it.

`pkg/storage/objstore`, the one-object-per-key engine: `New` returns an
`*Engine`, with the options `WithCredentialFiles`, `WithOwner` and
`WithOwnerOnlyTree`, and the methods `Provider`, `SettlePending`, `Reclaim`,
`ReleaseClaim` and `ReleaseOwner` beside `Storage`'s. `CheckProvider`,
`Providers`, `RegisterProvider`, `RejectCredentialSettings`, `NamespaceKey`
and `OwnerMarkerHeldBy` open no engine. The refusals are in the table under
"Error semantics"; the format and record errors are:

```go
type FormatMarkerMissingError struct{ Provider string }   // non-empty store, no marker
type FormatVersionMismatchError struct{ Found, Want string }
type InTreeJournalError struct{ Provider string }
type RecordCorruptError struct{ Name, Reason string }     // hashed record unparseable
type KeyMismatchError struct{ Name string }               // hashed record holds another key
type LSMFormatMarkerMissingError struct{}                 // non-empty bucket, no marker, segment layout
```

`pkg/storage/file` — at-rest encryption is an option of `New`:

```go
func New(dir string, opts ...Option) (*Engine, error)
type Option func(*options)
type Encryptor interface {      // satisfied by *atrest.Encryptor
	Enabled() bool
	Wrap(base filesys.FS) filesys.FS
}
func WithEncryptor(enc Encryptor) Option   // nil or disabled: plaintext
func WithSyncObserver(o *syncwatch.Observer) Option   // times each fsync; nil keeps the default

type FormatMarkerMissingError struct{ Dir string }
type FormatVersionMismatchError struct{ Found, Want string }
type AtRestMismatchError struct{ Dir, Found, Want string }   // "plaintext" | "encrypted"
type SealedError struct{ Err error }                         // a seal has begun
type RecordCorruptError struct{ Path, Reason string }
type KeyMismatchError struct{ Path string }
type NameKeyLengthError struct{ ... }                        // damaged record-name key
```

A journal that cannot be read or written is `JournalCorruptError` or
`JournalWriteError`.

`pkg/atrest` — the one at-rest seam, shared by Pebble and the file engine:

```go
func New(barrier *seal.StorageBarrier) *Encryptor   // nil barrier: disabled
func (e *Encryptor) Enabled() bool
func (e *Encryptor) Barrier() *seal.StorageBarrier
func (e *Encryptor) FS() filesys.FS
func (e *Encryptor) Wrap(base filesys.FS) filesys.FS   // over any store's base FS
```

`pkg/filesys` is the store-neutral file-system interface (standard library
only) that `pkg/seal/encfs` and `pkg/atrest` are written against, so an
embedder that never opens Pebble does not compile it. `pkg/storage/pebble`
owns the one adapter between it and Pebble's `vfs.FS`:

```go
func VFS(fsys filesys.FS) vfs.FS
func FromVFS(fs vfs.FS) filesys.FS                             // nil: vfs.Default
func WrapVFS(base vfs.FS, wrap func(filesys.FS) filesys.FS) vfs.FS

opts.FS = pebblestore.WrapVFS(opts.FS, enc.Wrap)               // a Pebble store, encrypted
```

`filesys.Default.OpenDir` returns a handle whose `Sync` fsyncs the directory,
except on Windows, where `FlushFileBuffers` fails on a directory handle and
the `Sync` is a no-op, as in Pebble's own `vfs.Default`. A Pebble store opened
through `pebblestore.VFS(enc.FS())` therefore syncs its database directory on
Windows exactly as one over `vfs.Default` does.

```go
// pkg/server/lifecycle
func NewLocalStorage(backendType database.BackendType, dataDir string, enc *atrest.Encryptor,
	storageCfg qrdbconfig.StorageConfig) (storage.Storage, error)
```

`NewLocalStorage` opens `pebble`, `file` and `objstore` through `enc`; it is
the constructor every standalone node store goes through — the daemon, the SDK
node and the embedded server. It opens `pebble` and `objstore` with
`storageCfg`'s `CacheSize`, `WALDir` and `MaxOpenFiles` (a zero keeps
`pebbleStorage.DefaultConfig`'s value), and `objstore` also with its `Objstore`
section. Before it opens anything it refuses a backend it does not know, a
persistent backend with no data directory, a configured path that lies inside
another backend's store, and a data directory that already holds another
backend's node store ("Error semantics"). The embedded server's `standalone.ServerConfig` carries the three
Pebble fields itself. A raft replica's `file` storage takes the same
encryptor from `statemachine.StorageConfig.Encryptor`.

An isolated tenant's records on a standalone node live in a home store of
their own (`lifecycle.LocalTenantHomes`), opened under the tenant's barrier: a
Pebble store on a `pebble` or `file` node, the segment layout under the bucket
prefix `tenant-homes/<tenant id>` on an `objstore` node, and a memory store on
a `memory` node.

A database's `backend: objstore` with no `objstore` block opens through
`lifecycle.DatabaseObjstoreOpener`, built with `NewDatabaseObjstoreOpener`.
`Open` opens the segment layout in the node's bucket under `db-<instance>`;
`Destroy` deletes the database's objects, then its local files, and returns the
provider's error with the local files kept, so a failed drop can be retried.
`WithObjstoreTenantEncryptor` supplies a tenant's encryptor.

`pkg/database` — re-encrypting a `file` store under a new key, the file
engine's counterpart of `ReencryptPebbleStore`:

```go
func ReencryptFileStore(ctx context.Context, srcDir string, srcEnc *atrest.Encryptor,
	dstDir string, dstEnc *atrest.Encryptor) (count int64, err error)
func VerifyReencryptedFileStore(ctx context.Context, srcDir string, srcEnc *atrest.Encryptor,
	dstDir string, dstEnc *atrest.Encryptor) error

type NodeStoreMigration struct {
	// ...
	StoreDirs     []string // Pebble stores
	FileStoreDirs []string // file stores
}
```

Both open the source under `srcEnc` and the destination under `dstEnc`
through `file.New`, so every record is decrypted under the old key and
re-sealed under the new one. A copy failure, cancellation included, is
`ReencryptCopyError`; a verify that finds a differing key, value or record
count is `ReencryptVerifyMismatchError`. The node migration journals every
directory of both lists and swaps them together.

The volume pool surface is in
[../volume-pools/engineering.md](../volume-pools/engineering.md).

## Invariants

- **An engine returns an error from `Update` only when the state machine cannot
  continue.** Raft treats a non-nil `Update` error as a fatal apply failure, so
  returning one for an outcome that is a deterministic consequence of valid
  committed input — an opcode this engine does not implement, a subsystem it was
  not constructed with — stops `lastApplied` advancing and costs the shard every
  subsequent linearizable read, on every engine sharing it. Such an outcome is
  ENCODED into `sm.Result.Data` instead. The error itself declares which it is,
  by implementing `protocol.CapabilityError`; anything that declares nothing is
  a fault and halts. `pkg/engine`, `pkg/store` and `pkg/statemachine` share one
  classifier, `statemachine.ResolveApplyError`, and `test/buildgates` fails the
  build if an apply seam does not route through it. The full contract is in
  [key-value/engineering.md](../key-value/engineering.md#refusal-and-fault-at-the-apply-seam).
- **`Storage` is a cross-repo contract.** go-xkms imports
  `go-qrdb/pkg/storage` for its storage operations. Changing the signature
  breaks go-xkms.
- **An operation issued THROUGH a closed engine returns an error; it never
  panics.** Every backend answers every post-`Close` operation with an error
  that `errors.Is(err, ErrStorageClosed)` matches, including the two methods
  whose signatures cannot return one — `Batch` and `NewIterator` hand back the
  shared inert handles from `NewClosedBatch` / `NewClosedIterator`, which
  report the closure from each of their own methods. A backend that improvises
  its own answer here is a defect: this is one implementation shared by all of
  them so it cannot drift into four dialects.
- **A handle the caller created BEFORE `Close` and kept afterwards is a
  different case, and the boundary is deliberate.** The gate makes handle
  *creation* atomic with respect to `Close`; it does not wrap each `Next` on an
  iterator already in flight, which would put a gate acquisition on every
  element of every scan to police a caller lifetime bug. On the PebbleDB
  backend such an iterator does **not** panic — it holds a reference
  to the LSM version it was created against and keeps serving that pinned,
  internally consistent view. It does not report the closure. The leak is not
  silent either way: `Close` returns an error naming the leaked handle, which
  is the caller's signal to close its iterators first.
- **`Close` on the PebbleDB backend waits for in-flight operations.** PebbleDB
  answers a use-after-close with a panic rather than an error, so a bare
  closed-flag check is advisory: the check and the DB call are two steps and
  `Close` fits between them. The backend holds a reader gate across both, and
  `Close` takes it exclusively. The other backends release no resource whose
  use-after-close is fatal and do not carry the gate — after `Close` returns
  all four are identical, and only PebbleDB needs the ordering *during* it.
- **A closed engine's iterator is not an empty range.** `Error()` reports
  `ErrStorageClosed`; a scan that silently returned "no keys" from a closed
  store would be a wrong answer rather than a loud one.
- **The interface satisfies go-quicraft's `seal.StorageBackend` by duck
  typing** — no embedding, no import. Both sides must stay compatible by
  agreement, and there is no compiler check across the repo boundary.
- **No engine isolates tenants.** Isolation is applied above this layer, by
  the tenant's isolation mode.
- **Engines store what they are given.** Encryption is the barrier's layer;
  revisions are the state machine's.
- **One at-rest mechanism for every on-disk backend.** Under the seal,
  `pebble` and `file` write every file through `atrest.Encryptor`'s
  encrypting file system and nothing else; neither carries a cipher of its
  own. A new backend that writes files takes the encryptor's file system; it
  does not add a second mechanism.
- **A `file` store never mixes postures.** Its plaintext marker records
  `encrypted` or `plaintext`, and `New` refuses the other
  (`AtRestMismatchError`). The marker is the only plaintext file in an
  encrypted store.
- **A sealed barrier fails every record read and write.** On a `file` store a
  read, `Exists` included, returns `seal.ErrSealed`: the encrypting file system
  cannot unwrap a file's key, nor the record-name key. Once a seal has begun,
  `New` and every mutation are refused with `*file.SealedError`, which wraps
  `quiesce.ErrSealing`.
- **On the segment layout, encryption is in the remote.**
  `atrest.Encryptor.Wrap` covers the WAL and MANIFEST and never sees an object
  written through `remotelsm.WithRemote`; `EncryptedRemote` seals each whole
  object with the same barrier. The cache sits below it and holds sealed bytes.
- **On the segment layout, an object name carries no key.** It is a store
  prefix that go-qrdb chooses, then Pebble's own name. A key or a database name
  in one is a defect.
- **One prefix, one creator id, one store.** A store that lost its local files
  gets a fresh prefix; it never reopens the old one. Two live Pebble instances
  under one prefix would corrupt each other.
- **A provider is released once, after the last call.** Every call on the
  one-object-per-key engine holds its lifetime lock shared; `Close` waits for
  the calls already running, then closes each provider it opened once. `New`
  releases every provider it created when the open fails.
- **A database's object-storage namespace has one owner.** `objstore.New`
  with `objstore.WithOwner` records the owner in the owner marker object
  (`qrdb-objstore-owner`, beside the format marker, outside every key) on the
  first open, and refuses every later open by a different owner with
  `objstore.NamespaceOwnedError`, so two databases configured onto one bucket
  or path cannot read, overwrite or reclaim each other's objects;
  `objstoredb.Open` opens each database as its own owner, and the standalone
  node's store opens as `objstore.NodeStoreOwner`, which no database may
  open. Within one process a namespace is open by one owner at a time: an
  open by another owner, or unowned, while it is held, or of a namespace
  recorded as the node's, is refused with `objstore.NamespaceInUseError`; a
  `local` root nested in, or holding, another open engine's root is refused
  with `objstore.OverlappingRootError`, since each listing would walk into
  the other's objects. The namespace identity (`objstore.NamespaceKey`) is the
  provider and its location settings in canonical form: a `local` root is
  its absolute, symlink-resolved path (a symlink and its target are one
  namespace), an `s3` namespace is its bucket and its canonical endpoint, an
  `azure` one its account, container and canonical endpoint, and a `gcs` one
  its bucket alone, not its project; a setting that only tunes the provider
  does not split a namespace. `Reclaim` deletes only the canonical record
  names (`k/`, `h/`), the commit journal and the format marker, and keeps the
  owner marker, so a drop that stops after reclamation reopens the namespace
  as the same owner and no other database claims it meanwhile.
  `ReleaseOwner` reclaims, then deletes the marker only when it names this
  owner and nothing else remains. A namespace still holding foreign objects
  keeps it, and the release fails with `objstore.NamespaceRetainedError` until
  they are gone. A marker that names another owner, or none, is a release
  already done. An owned open of a namespace with no owner marker that holds any
  object besides the format marker is refused with
  `objstore.UnownedNamespaceError` (its provider and object count) before
  either marker is written, so the refusal writes and deletes nothing and
  data no owner recorded is never adopted; a namespace holding only the
  format marker (an owned open that stopped between the two markers) is
  empty and is claimed. Every claim is therefore on an empty namespace, and
  `ReleaseClaim` gives back a failed create's claim by releasing the
  namespace the open claimed whole (`ReleaseOwner`); a namespace the open
  found already its own is left as it was. A
  database's owner (`objstoredb.Open`) names its tenant, its name and its
  incarnation (`DatabaseConfig.Incarnation`, set by the manager before every
  open, never persisted), so a database of the same tenant and name created
  after a drop is refused the namespace while the dropped incarnation still
  holds it, and the dropped incarnation's release, retried later, reads the
  marker first and reclaims nothing of a namespace its successor owns. An `objstore.New`
  that wrote its owner marker and then fails (commit journal recovery) gives
  the claim back with `ReleaseClaim`'s rules before releasing its providers;
  when that undo fails too it returns `objstore.ClaimUndoError` carrying both
  causes, and the later release is `ReleaseOwner` of the empty namespace it
  claimed. The markers are written without a conditional put, so the
  ownership guarantee holds within one process or cluster: one deployment
  per bucket or prefix, and no `local` root shared between nodes.

## Configuration

```yaml
storage:
  backend: pebble        # pebble | memory | file | objstore
  cache_size: 0          # block cache bytes; 0 = 512 MiB
  wal_dir: ""            # separate WAL directory; empty = data dir
  max_open_files: 0      # 0 = 2000
  max_open_homes: 0      # standalone tenant homes open at once; 0 = 128
  objstore:              # used when a backend is objstore
    provider: local      # local (default) | memory | s3 | gcs | azure
    settings: {}         # passed verbatim to the go-objstore factory; never a credential
    credentials:         # optional; empty = the provider's default chain
      key_file: ""       # owner-only file holding the access key ID
      secret_file: ""    # owner-only file holding the secret (alone: an account key)
```

`cache_size`, `wal_dir` and `max_open_files` tune the standalone data plane's
Pebble engine, under `backend: pebble` and `backend: objstore` alike. A raft replica's state machines
open their own Pebble stores and do not read them. `max_open_homes` limits how
many tenants' homes (`lifecycle.LocalTenantHomes`) a standalone node keeps open;
it does not apply to the `memory` backend, and a negative value is refused.

The provider credential is a **file reference**, never a value. A credential
setting in `settings` (go-objstore's `common.RejectCredentialSettings` list,
e.g. `secret_key`, `access_key_id`, `account_key`) is refused by `qrdbd start`
at load with a `config.ValidationError` on `storage.objstore.settings`, through
the storage seam's `objstore.RejectCredentialSettings` (an
`*objstore.CredentialSettingError` naming the setting), and by
`objstore.New` at every open, through the same function and before any
provider's creator runs, so a creator added through `objstore.RegisterProvider`
that does not delegate to a go-objstore `Configure` never receives the value;
`pkg/config` itself does not import go-objstore, because a lean standalone
embedder compiles it without that module. Any other key under `credentials` is
refused at load with a `config.UnknownFieldError`. No refusal carries the
value. `objstore.New` takes `objstore.WithCredentialFiles`: it reads each file
through `secure.ReadFileHandle`, straight into a go-enclave locked-memory
handle (one trailing line ending stripped; a file other than a regular,
owner-owned file of mode `0600` or tighter, empty, or over 64 KiB is refused),
passes the handles to go-objstore as a `common.Credentials` for the data and
the journal store, and destroys both before it returns, on success and on
every failed-open path: go-objstore backends take what they need during
configuration and retain no handle. Before reading any file, `objstore.New`
refuses a reference the provider would ignore with an
`objstore.CredentialIgnoredError` naming the provider, the credential and the
file: at the go-objstore release `go.mod` pins (`v0.9.2-alpha`), `s3` reads
the key and the secret, `azure` reads only the secret (as the account key),
and `gcs` (Google application default credentials), `local` and `memory` read
none (`TestProviderCredentials_MatchThePinnedProviders` holds that table). Accepting
such a reference would open the store under the provider's ambient identity
while the operator believes the configured credential is in use. A provider
added through `objstore.RegisterProvider` declares its reads there instead;
the pinned table is never written, and a name go-objstore ships is refused
even when its build tag leaves it out of the binary, so a registration cannot
change what a shipped provider reads, nor be answered with a shipped
provider's pinned reads in place of its own declaration. The registered
creator lives in the seam's own `sync.Map`, which `New` consults before
go-objstore's factory: the factory keeps its creators in an unsynchronized
map, filled only by its package initialisation, so writing a registration
there would race every concurrent registration and open. `New` resolves the
provider once, before any file is read, and both checks the reads and opens
the stores with that one resolution: a name neither registry knows is refused
as unsupported then, so a registration completing during the open can never
supply a creator that skipped the credential check. The
file is opened with `O_NONBLOCK` and every check runs on the opened descriptor
(`fstat`), so a FIFO or device is refused at once instead of blocking the
open. File references were chosen over
environment variables (readable in `/proc/<pid>/environ` and copied into an
unzeroizable Go string) and over `pkg/credentials` (which stores through a
`StorageBarrier` and so cannot hold the credential that opens the storage).

`pkg/config.StorageConfig` also carries `volume_pools` and
`allow_degraded_volume_boot`; see
[../volume-pools/engineering.md](../volume-pools/engineering.md).

A composer can replace the configured backend of a **standalone** node's data
plane: `server.WithStorageFactory` / `node.WithStorageFactory` take a
`func(dataDir string, dataPlaneFS filesys.FS) (storage.Storage, error)`, and the
node closes what it returns. A factory that writes files must route its I/O
through the `filesys.FS` it is given (a Pebble store through
`pebblestore.VFS(dataPlaneFS)`) so the data stays under the barrier. The
data-plane FS names host paths (`filesys.HostFS`), and the adapter takes its
database lock through Pebble's own default file system: a host file's lock
belongs to the process, so every Pebble store in the process locks through
that one owner, whichever way it was opened, with the platform's own lock
(`LockFileEx` on Windows). Such a store holds its database lock whether or not
the barrier is enabled; a second open of a held directory, in this process or
another, fails rather than waits. A
**clustered** node's `disk` and `fast` replicas take a composer's storage
through `node.WithReplicaStorageFactory`, a
`func(shardID, replicaID uint64, dir string, dataPlaneFS filesys.FS) (storage.Storage, error)`
called once per replica with that replica's own directory; the node closes
each storage with its replica, and a factory error fails the replica's open
with `statemachine.ReplicaStorageOpenError`. The clustered MVCC store and the
state machines that carry their own storage refuse the option with
`statemachine.ReplicaStorageNotApplicableError`. The seal store is node-local
by design and not behind either factory. See [release/extension-seams.md](../release/extension-seams.md).

Raft-mode state machines select their backend separately with
`raft.sm_storage` (`pebble` default, `file`, `memory`) — see
[../run-modes/engineering.md](../run-modes/engineering.md). Objstore is refused
as a hot apply path. Every raft state machine commits a multi-key transaction
or batch through `Backend.ApplyAtomic`, which each of the five backends
implements all or nothing: one `storage.Batch` for `disk`, one acquisition of
every touched shard's lock for `fast` and the in-memory ones
([../key-value/engineering.md](../key-value/engineering.md)).

Cloud object-storage backends come from go-objstore and are build-tag gated:
`WITH_AWS_S3`, `WITH_GCP_STORAGE`, `WITH_AZURE_BLOB`,
`WITH_GLACIER`, `WITH_AZURE_ARCHIVE`.

## Error semantics

| Condition | Behavior | Fails closed? |
|---|---|---|
| Key absent on `Get` | not-found, distinct from an empty value | n/a |
| Any operation after `Close` | error matching `ErrStorageClosed`, on every backend | **yes** |
| `Batch()` / `NewIterator()` after `Close` | inert handle reporting `ErrStorageClosed` from every method | **yes** |
| `Close` racing an in-flight PebbleDB operation | the operation completes, or returns `ErrStorageClosed`; never a panic | **yes** |
| Closed store reaching gRPC / REST | `Unavailable` / `503`, not `Internal` / `500`, on **every verb** — read, write, lease-write and batch alike | yes |
| Iterator created before `Close` and advanced after it | serves its pinned version; never panics. `Close` reported the leak | — |
| Backing directory unwritable | error at open, not at first write | **yes** |
| Objstore configured as a hot apply path (`raft.sm_storage`, a database's raft state storage) | validation error | **yes** |
| `NewLocalStorage` with a backend it does not know | `lifecycle.UnsupportedLocalBackendError` | **yes** |
| `NewLocalStorage` with a persistent backend and no data directory, or with a `storage.wal_dir` or `local` provider `path` that is, or lies inside, another backend's store directory | refused before any file is created (`lifecycle.LocalStorageError`) | **yes** |
| A data directory that already holds another backend's node store | refused at open (`lifecycle.StoreBackendMismatchError`), naming the backend found and the one configured | **yes** |
| Segment layout opened while its barrier is sealed | refused at open (`lifecycle.ObjstoreBarrierSealedError`) | **yes** |
| A tenant's objstore database whose tenant key cannot be resolved | refused at open (`lifecycle.ObjstoreTenantKeyError`); never opened under the node key | **yes** |
| An objstore database's instance marker unreadable, or missing beside local state | refused at open (`lifecycle.ObjstoreInstanceError`) | **yes** |
| Segment layout opened on a bucket in the one-object-per-key layout, or a non-empty one with no format marker | refused at open (`objstore.FormatVersionMismatchError`, `objstore.LSMFormatMarkerMissingError`) | **yes** |
| `QRDB-CREATORID` unreadable, or differing from the id the MANIFEST records | refused at open (`remotelsm.CreatorIDError`) | **yes** |
| An objstore database (no `objstore` block) whose objects cannot be deleted at its drop | the drop fails and can be retried; the local files are kept | **yes** |
| Objstore provider credential inline in `storage.objstore.settings` or `credentials` | refused by `qrdbd start` at load (`config.ValidationError`, `config.UnknownFieldError`) and by `objstore.New` at open (`objstore.CredentialSettingError`), naming the key, never the value | **yes** |
| Objstore `key_file` without `secret_file` | refused at load (`config.ValidationError` on `storage.objstore.credentials.secret_file`) and at open (`objstore.ErrCredentialKeyWithoutSecret`) | **yes** |
| Objstore credential file referenced for a provider that does not read it (`key_file` on `azure`; either file on `gcs`, `local` or `memory`) | refused by `qrdbd start` and the SDK node constructors at load (`config.ValidationError` on `<section>.credentials.key_file` or `.secret_file`) and at open, before any file is read (`objstore.CredentialIgnoredError` under both), naming the provider and the file | **yes** |
| Objstore provider `glacier` or `azurearchive` (an archive tier) | refused at load (`config.ValidationError` on `<section>.provider`) and by `objstore.New`, `objstore.OpenStore` and `objstore.CheckProvider` alike (`objstore.ArchiveTierUnsupportedError`), before any setting is checked or file read | **yes** |
| Objstore provider this binary does not open (unknown name, or a cloud backend its build tags leave out) in `backup.destination` or in the `storage.objstore` of a standalone objstore node | refused by `qrdbd start` and the SDK node constructors at load (`config.ValidationError` on `<section>.provider`, `objstore.UnsupportedProviderError` under it), before any listener or store opens, and again at open. A `storage.objstore` section the node never opens is refused only for an inline credential | **yes** |
| Objstore provider configuration checked before an open (`objstore.CheckProvider`) | the refusals `New` and `OpenStore` make before reading a credential file, in their order (empty provider, archive tier, inline credential, unknown provider, ignored credential reference, key without secret), from the one `preflight` all three call; reads no file and runs no creator; a nil answer does not say the files exist or the backend accepts the settings | **yes** |
| Objstore credential file missing, not a regular file (a FIFO is refused without blocking), not owner-only, empty or too large | refused at open (`objstore.CredentialFileError` wrapping `secure.FileHandleError` / `FileModeError` / `FileOwnerError`) naming the file, never the value | **yes** |
| Objstore credential handle unreadable inside go-objstore | refused at open (`objstore.CredentialUnavailableError`) naming the files | **yes** |
| A database's own `objstore` block with an unusable credential file, a `key_file` without a `secret_file`, a credential in its `settings`, or a reference its provider does not read | the create fails before the provider's creator runs, with an error matching `objstore.CredentialFileError` (naming the file), `objstore.ErrCredentialKeyWithoutSecret`, `objstore.CredentialSettingError` (naming the setting) or `objstore.CredentialIgnoredError`; no catalog record, no data directory, no credential value in the error. A `databases:` entry so refused fails `qrdbd start`, and a later start does not list the database | **yes** |
| Objstore opened on a non-empty store without its format marker, or with another version | refused at open (`objstore.FormatMarkerMissingError`, `objstore.FormatVersionMismatchError`) | **yes** |
| Objstore opened onto a namespace whose owner marker names another owner (a second database on one bucket or path) | refused at open (`objstore.NamespaceOwnedError`), naming the recorded and the requesting owner; nothing read or written | **yes** |
| Objstore opened in a process where another owner, or an unowned engine, holds the namespace open, or onto the node store's namespace (`objstore.NodeStoreOwner`) | refused at open (`objstore.NamespaceInUseError`) | **yes** |
| Objstore `local` root nested in, or holding, the root of another open engine | refused at open (`objstore.OverlappingRootError`), naming both roots | **yes** |
| The drop of a database with its own `objstore` block, whose namespace release fails | the drop succeeds; one WARN; the `<data-dir>/releasing/` entry is retried at the end of `Manager.OpenAll` and before the next objstore create ([../databases/engineering.md](../databases/engineering.md)) | no |
| Objstore `local` store holding a commit journal inside its data tree (the journal belongs in the sibling `<path>.journal` tree, derived from the physical root: absolute, cleaned and with every symlink resolved, so a symlink and its target open one data tree and one journal) | refused at open (`objstore.InTreeJournalError`); not recovered, restore from a backup | **yes** |
| Objstore hashed record truncated, malformed, or holding a key other than its name's | refused on read and listing (`objstore.RecordCorruptError`, `objstore.KeyMismatchError`) | **yes** |
| Non-pebble `sm_storage` with a state machine that carries its own storage (anything but `disk`, `fast`) | rejected (`SMStorageNotApplicableError`) | **yes** |
| A multi-key transaction or batch whose commit fails | nothing applied, on disk or to readers (`Backend.ApplyAtomic`) | **yes** |
| Seal barrier enabled with `sm_type: disk`/`fast` over `pebble` `sm_storage` | opened on the barrier's encfs (`atrest.Encryptor.FS`): every sstable, WAL and manifest encrypted | — |
| Seal barrier enabled with `sm_type: disk`/`fast` over `file` `sm_storage` | opened on the barrier's encfs (`file.WithEncryptor`): every record file and the commit journal encrypted | — |
| Seal barrier enabled with standalone `storage.backend: pebble` or `file` | opened on the barrier's encfs: every file but the `file` engine's format marker encrypted | — |
| Seal barrier enabled with standalone `storage.backend: objstore` | the Pebble engine's WAL and MANIFEST opened on the barrier's encfs, every bucket object sealed by the encrypting remote (`objstore.NewEncryptedRemote`); no `unencryptedAtRest` entry | — |
| `file` store opened in the other at-rest posture (written plaintext, opened under the seal, or the reverse) | refused at open (`file.AtRestMismatchError`), nothing read | **yes** |
| Read on an encrypted store while the barrier is sealed | `seal.ErrSealed` from the encrypting file system | **yes** |
| `file` store opened or written once a seal has begun | `file.SealedError`, wrapping `quiesce.ErrSealing` | **yes** |
| Node encryption migration whose re-encrypted `file` store differs from its source | `ReencryptVerifyMismatchError`, wrapped in `MigrateStoreDirError` naming the directory; the migration rolls back before any swap and the store stays under the old key | **yes** |
| Opcode an engine has no handler for | refused in the result payload; the apply loop keeps advancing | **yes** |
| Engine write fault under a committed entry | returned from `Update`, halting Apply on that replica | **yes** |

## Persistence

- **File engine**: a hashed, flat, content-addressed layout — each key's
  record is named by the hex SHA-256 digest of the key (in an encrypted
  store, the hex HMAC-SHA-256, [RFC 2104](https://www.rfc-editor.org/rfc/rfc2104),
  under the store's record-name key), sharded two levels
  deep (two hex characters per level), holding `[keyLen:4 BE][key][value]` —
  with atomic temp-file + rename + fsync writes, every `MkdirAll`-created
  directory's parent fsynced too, and an all-or-nothing commit journal
  replayed at open and before the next mutation
  (`pkg/storage/file/journal.go`), plus the
  `storage.Syncer` seam. That durability is why it is permitted as a hot
  apply path. The layout is an on-disk format with no migration from any
  other; see
  [architecture.md](architecture.md#the-file-engine-a-hashed-flat-content-addressed-layout).
  Writes are serialized across processes by an advisory OS lock on
  `.qrdb-file-lock` (`pkg/util/filelock`, a thin wrapper over `flock(2)` /
  `LockFileEx`) plus an in-process mutex; `Exclusive` exposes it for a guarded
  read-check-write; see
  [architecture.md](architecture.md#the-file-engine-a-hashed-flat-content-addressed-layout).
  `Delete` removes only the record, never its (fixed, bounded) shard
  directories, for the reason that doc gives: a batch commit writes its keys
  concurrently, which makes pruning them on a point-in-time emptiness check a
  race. The format version is 4
  (`formatVersion`, `pkg/storage/file/file.go`). `New` refuses a non-empty data
  directory lacking a matching format-version marker
  (`FormatMarkerMissingError`, `FormatVersionMismatchError`), or one whose
  marker records the other at-rest posture (`AtRestMismatchError`). With an
  enabled encryptor every record, the journal and the record-name key
  (`.qrdb-file-names`) are written through the barrier's encrypting file
  system; the marker (`4/encrypted`) is the one plaintext file. The layout has
  no key-length or path-depth dependency at all; the global key-length cap (`protocol.MaxClientKeyLength`, 65,535
  bytes) is a client-input policy enforced before and at Apply, independent
  of any particular backend's constraints.
- **File engine commit cost**: a batch commit publishes its journal durably,
  then writes its records, then clears the journal, all under the write lock.
  The records are reduced to the last operation per key first, so a batch
  that writes one key twice leaves the in-order final state, and the distinct
  keys are then written concurrently, at most 32 at a time
  (`applyConcurrency` in `pkg/storage/file/batch.go`), so their fsyncs
  overlap rather than queue. A record write that fails fails the commit and
  leaves the journal in place; the next mutation in any process, or the next
  open, replays it first, and fails if it cannot. `storage.ApplyFunc`
  states the contract that permits this: distinct keys may be applied in any
  order or concurrently.
- **Standalone group commit** (`pkg/backend/local.go`): proposals that
  arrive while one `Update` is in progress queue behind it, and the proposer
  that next holds the apply token applies the whole queue in one `Update`, so
  concurrent writers share one commit and its fsyncs instead of paying for
  one each. Every proposal is acknowledged only after the `Update` that
  applied it returns, so no write is acknowledged before the fsync covering
  it. Indices stay consecutive and applies stay sequential. An `Update` error
  fails every proposal in its group, and a panic in `Update` completes the
  group with `ApplyAbortedError` and releases the token. A proposer whose
  context is cancelled still has its proposal applied with its group: once
  queued, a write is not withdrawn. There is no setting; a lone proposal is a
  group of one.
- **Segment layout** (`objstore` on Pebble): SSTables in the bucket, WAL,
  MANIFEST and `QRDB-CREATORID` in the store's `objstore-lsm` directory, and a
  read cache in `objstore-lsm-cache`. The bucket's `qrdb-objstore-format`
  marker is version `3`. Prefixes and local directories are in
  [architecture.md](architecture.md#object-storage-under-pebble-the-segment-layout).
- **Objstore engine, one object per key**: one object per key, named by the key's encoding,
  never by the key itself. A key whose segmented lowercase hex name fits the
  provider's 1,024-byte limit is stored as `k/<hex…>_`, with its value as the
  body. A longer key is stored as `h/<sha256-hex>`, with a
  `uvarint(len(key)) || key || value` record that every read verifies. Every
  key up to the global key-length cap (`protocol.MaxClientKeyLength`, 65,535
  bytes), whatever its bytes, round-trips on every provider. `New` refuses a
  non-empty store lacking the `qrdb-objstore-format` marker for version `2`
  (`FormatMarkerMissingError`, `FormatVersionMismatchError`), so a store
  written in any other layout is refused, not misread. An owned open
  (`WithOwner`) also writes the `qrdb-objstore-owner` marker, whose body is
  the owner's name; it is outside every key, `Reclaim` keeps it and only
  `ReleaseOwner` or `ReleaseClaim` deletes it (Invariants).
  There is no migration. See
  [architecture.md](architecture.md#the-objstore-engine-encoded-object-names).
  A batch commits through a single journal object (publish, apply, clear;
  `pkg/storage/objstore/journal.go`), replayed at open. A commit that fails
  after it may have published its journal leaves the engine with a pending
  commit, and the next `Set`, `Delete`, `DeleteRange`, `CompareAndSwap` or batch commit
  completes it before being accepted: a swap is never decided against a
  half-applied batch, and no write lands where a later replay would apply the
  batch over it. A batch commit excludes every other writer from its journal
  publish to its outcome, and a `Set` or `Delete` checks for a pending commit
  and writes under one lock, so a commit cannot fail between that check and
  that write; `Set` and `Delete` still run concurrently with each other. While
  the provider still cannot apply the journal, that next write fails and the
  journal stays.
- **Pebble engine**: an LSM store; the production default.
- **Memory engine**: nothing survives the process.

## Test strategy

- **Unit**, per engine, against the same interface conformance suite — an engine
  that passes it is usable everywhere the interface is accepted.
- **Engine behaviour**: the journal's crash-mid-write replay; the format
  marker; at-rest encryption (no key or value readable on disk, the sealed
  error while sealed, the posture marker); re-encryption of a `file` store;
  group commit; the cross-process lock; arbitrary keys (fuzz and seeded
  property tests); objstore object-name encoding. Every function has a happy
  path and an error path.
- **Parity cells**: the storage parity tests and the `sdk/go/conformance`
  matrix run every engine through the same cells. The binary-key cells
  (`pkg/storage/binary_parity_test.go`, `binary_key_parity_test.go`) hold every
  engine to the same answer for every single byte, a NUL-prefixed table under
  scans and `List`, keys shaped like paths (separators, `..`, a drive letter,
  control characters, an embedded NUL), a key long enough that objstore names
  it by hash, and binary keys through a batch, a rollback and a snapshot. The
  file-engine cells run on
  tmpfs (`pkg/testutil/memdir`), so a deadline measures the code, not the disk.
- **Fault-injection seams**: a slow fake sync for group commit, a failing
  record sync recovered from the journal, failing lock and unlock calls, and
  provider read, list, exists and delete faults for objstore. The
  cross-process lock is proven by re-executing the test binary as competing
  processes over one `file` database.
- **Integration**: real daemons over `file` and `pebble` replica storage,
  sealed and unsealed, including enabling encryption from strategy `none`
  (`make integration-test-storage-engines`). The commit benchmarks
  (`make bench-storage-file`) keep a real disk.

## Observability

Storage errors surface as typed errors at the service boundary rather than as
backend-specific messages. A closed store is reported to an operator as a
`503`/`Unavailable` — a node going away, not a fault — and is matched in code
with `sdk.IsStorageClosed`, never by comparing the message.

**The classification is per-condition, not per-verb.** It lives in
`pkg/api/errclass`, the one table every transport renders, among the rows that
win however deeply the condition is wrapped, so the wrapper rows
(`ReadError`, `ProposeError`, `BatchError`) cannot claim it first. A
`GET` meeting a dying node and a `PUT` meeting one are the same fact and get
the same status.
