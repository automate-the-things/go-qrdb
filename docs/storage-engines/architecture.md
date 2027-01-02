# Storage Engines — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
>
> What the SPEC row `object-storage-lsm` still leaves unbuilt is listed in
> "Not built" below. Volume pools are documented in
> [../volume-pools/](../volume-pools/).

## Problem

The layer that decides *what history is kept* and the layer that decides *where
bytes land* have different lifetimes and different failure modes. Fusing them
makes every new backend re-implement revision handling, and makes tenant
isolation a per-backend concern rather than a composed one.

## Shape chosen

A narrow `Storage` interface with several implementations. Tenant isolation is
not in it: which database and barrier a tenant uses is decided above it.

```go
type Storage interface {
	Reader                                  // Get, NewIterator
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

The interface is also compatible with go-quicraft's `seal.StorageBackend` **via
Go duck typing** — no explicit interface embedding is required, so the two
projects share a shape without either importing the other's declaration.

### Engines

| Engine | Package | What it is |
|---|---|---|
| File | `pkg/storage/file/` | hashed, flat, content-addressed filesystem mapping; shard configs, metadata |
| Memory | `pkg/storage/memory/` | in-memory, for tests and ephemeral data |
| PebbleDB | `pkg/storage/pebble/` | production-grade, extracted from the Raft state machine |
| ObjStore, segment layout | `pkg/storage/pebble/` over `pkg/storage/objstore/`'s remote | the Pebble engine with its SSTables in a go-objstore bucket: the standalone node's `storage.backend: objstore`, and a database's `backend: objstore` with no `objstore` block of its own |
| ObjStore, one object per key | `pkg/storage/objstore/` | arbitrary byte keys under encoded object names: a database with its own `objstore` block, and the SDK's `NewObjStoreStorage` |

An engine carries no tenant knowledge. A tenant's isolation mode is applied
above it; see
[multi-tenancy](../multi-tenancy/architecture.md#per-tenant-barriers).

### The file engine: a hashed, flat, content-addressed layout

A non-empty directory with no format marker, or with a marker naming another
version, is refused at open. The layout derives no path from the
key's bytes. A path derived from the key fails in ways that are fatal to a
replica: a key that is a `/` prefix of another collides with the other key's
parent directory, and a key of thousands of `/`-delimited segments exceeds
`PATH_MAX`. Either failure, returned from `SM.Apply` as a storage error, stops
`lastApplied` advancing on that replica, and on the system shard that takes
authentication down with it. PebbleDB and in-memory storage have no such path:
two keys are two byte strings.

Each key's record is named by the
**hex SHA-256 digest of the key** in a plaintext store, and by the **hex
HMAC-SHA-256 ([RFC 2104](https://www.rfc-editor.org/rfc/rfc2104)) of the key
under the store's record-name key** in an encrypted one (stdlib
`crypto/sha256` and `crypto/hmac`; no hand-rolled hashing; see "At-rest
encryption" below). Either name is sharded two levels deep by the first four hex characters (two
characters per level: 256 subdirectories per level, 65,536 leaf directories
in total — a small, FIXED number regardless of keyspace size). The record
file holds `[keyLen:4 BE][key][value]`: the real key travels with its value,
so a read can verify the stored key matches the one asked for, and a listing
can recover every key without a separate index.

This gives every key the same properties, independent of its length or
content:

- **Constant path length and depth.** No key, however deep or long, can
  produce `ENAMETOOLONG` or exceed a single filesystem's `NAME_MAX` — there
  is no segment derived from the key's bytes at all.
- **No collisions, no prefix relationships, no case or Unicode
  ambiguity.** SHA-256 collisions are not a practical concern, and a key is
  never a filesystem-meaningful prefix of another, because `/` is not read
  as a path separator.
- **A fixed, bounded set of shard directories.** `Delete` removes a key's
  record file but never prunes the (at most 65,536) shard directories that
  can ever exist. A batch commit applies its distinct keys concurrently, so
  a write and a delete of two keys that happen to hash into the same shard
  directory can be in flight at once. Pruning on a point-in-time "is it
  empty" check would race the write between its own `MkdirAll` and the file
  it then creates there.
  Keeping the fixed, small set of shard directories forever costs nothing
  measurable and removes that race entirely.
- **List and the iterator pay for it in I/O, not correctness.** A key's
  filename carries no information about the key (it is a hash), so a
  prefix scan or full iteration must open and decode every candidate record
  to recover its key. That is the deliberate tradeoff of a flat,
  content-addressed layout.

**Format version marker.** `New` writes a marker (`.qrdb-file-format`,
naming the current format version and the store's at-rest posture,
`4/encrypted` or `4/plaintext`) into a directory it finds empty, and
refuses to open a NON-empty directory that lacks one or names a different
version (`FormatMarkerMissingError`, `FormatVersionMismatchError`) — a
validity check, not migration code. A marker naming the other posture is
refused too (`AtRestMismatchError`); see "At-rest encryption" below. A
directory written in any other layout, or in a future format this binary
predates, is refused rather than silently misread: a version-3 directory
fails at open with `FormatVersionMismatchError`. "Non-empty" ignores
`lost+found`: a filesystem's own mount-root directory, never written by this
engine, so a mount root that holds nothing else is a fresh mount, not
unmarked data.

**Durability.** Every directory `MkdirAll` creates — the engine root and
each of a key's two shard levels — has its PARENT fsynced immediately after
creation, publishing the new directory entry. A record is written to a
temporary file, fsynced, renamed over the old one, and its directory is
fsynced. Within a batch commit, a
concurrent write that loses the race to create a shard directory a sibling
key just created, or that simply finds it already there, fsyncs the parent
itself before proceeding rather than trust that the creator's own fsync has
already landed — the two are unordered with respect to each other.

**Several processes on one directory.** The engine may be opened on the same
directory by more than one process — an application that loads a PKCS#11
module and the daemon serving the same token, for example. Every mutation
(`Set`, `Delete`, `DeleteRange`, `CompareAndSwap`, `Exclusive`, a batch
commit, and the open-time recovery) holds an
exclusive advisory operating-system lock, `flock(2)` on Unix and `LockFileEx`
on Windows, taken on a permanent, empty file in the engine root
(`.qrdb-file-lock`; like `lost+found`, it does not count as content when `New`
decides a directory is fresh). The lock is the kernel's, not a protocol of our
own, so a process that dies releases it. A mutex in the engine covers the other
goroutines of the same process, since an OS lock belongs to the open file.
`New` takes the lock around the format marker, journal replay and stray
temp-file cleanup, so a second process opening the directory waits for a write
in flight instead of deleting its temporary file or replaying its journal. A
process that dies during a batch commit leaves its journal behind; the next
mutation in any process, or the next open, finishes that commit first. The
format marker is checked first: a directory `New` refuses (a missing marker
beside content, or another format version) is refused before its journal is
replayed, so the refusal changes no record.

*Guarded writes.* `SaveIfAbsent`, `CompareAndSwap` and `CompareAndDelete` on a
database whose backend is `file` read a key and then write it, and that pair
must be indivisible. The engine therefore implements the optional
`storage.Exclusive` seam: `Exclusive(fn)` runs `fn` with the same lock held,
handing it a read/write view that does not take the lock again, and the
standalone backend runs each guarded verb inside it. Two processes racing a
swap on one counter cannot both pass the compare. A guarded multi-key batch
(`PutAllIfAllUnchanged`) is refused on this engine with
`kvstore.GuardedBatchUnsupportedError`: the view `Exclusive` hands out has no
batch.

*Readers take no operating-system lock* and stay correct: a record is replaced
by renaming a fully written temporary file over it, so a read sees the old
record or the new one. `Get` and `Exists` share the engine's mutex, so they wait
for a batch committing in the same process. `List`, `Snapshot` and iteration do
not: they are consistent per record, not across a batch committing at the same
time, in this process or another. The lock is advisory
and only binds processes using this engine; the directory must be on a local
filesystem, because `flock` is not dependable over network filesystems. Sharing
covers the `file` engine opened directly; a wrapper over the engine that does
not forward `Exclusive` gives its guarded verbs in-process exclusion only.

**The format reaches every `file.New` caller.** It is wider than
`raft.sm_storage: file` (`sm_type: disk`/`fast`) alone: `file.New` also
backs [database's `BackendFile` data plane](../databases/architecture.md),
every database's barrier-metadata store regardless of that database's own
configured backend (`pkg/database/manager.go`'s `openBarrierMetaBackend` —
deliberately backend-independent, since the metadata must survive a restart
even for an in-memory database), and the backup repository
`qrdbd start --backup-dir` names. Each opens its directory through the same
`file.New`, so each refuses a directory in another layout the same way. There
is no migration code and no in-place upgrade: a replica starts in an empty
directory and is rebuilt over raft's restore or from a backup.

**A `file`-backed backup is in the layout of the binary that wrote it.** A
binary with a different format version opens it as a `file.New` target and
refuses it (`FormatMarkerMissingError` or `FormatVersionMismatchError`)
rather than misreading it. There is no cross-version restore path for
`sm_storage: file`/`BackendFile` backups. See
[docs/backup-restore/user.md](../backup-restore/user.md).

**Operational note: keep `sm_storage` identical across a shard's
replicas.** Raft replicates the command log, not a storage representation,
so replicas composing different backends still apply the identical command
sequence and are not unsafe by construction — but nothing verifies this at
cluster join, and a backend-specific defect is the kind of thing a mismatch
would surface only indirectly, through a state-hash divergence (`qrdb admin state-hash`, see
[../clustering/api.md](../clustering/api.md#replica-state-hashes)). There is no
operational reason to mix it.

### At-rest encryption: one mechanism for every on-disk backend

**The file engine does its I/O through the barrier's encrypting file system,
the same one Pebble writes through.** There
is one at-rest mechanism for every backend that writes files, and no
file-specific cipher.

The mechanism is go-quicraft's `seal/encfs`, reached through
`pkg/atrest.Encryptor`. Each file it creates starts with a header carrying a
fresh per-file data key wrapped by the barrier, and its contents are sealed
with AES-GCM under that key. `atrest.Encryptor.FS` hands Pebble the encrypting
file system as `Options.FS`; `atrest.Encryptor.Wrap` layers it over the file
engine's own base file system, which `file.WithEncryptor` installs. A
`storage.backend: file` node store opens the engine this way
(`lifecycle.NewLocalStorage`) on the standalone daemon, the SDK node and the
embedded server alike, and so does a raft replica's `raft.sm_storage: file`.

What a `file` store leaves on disk under the seal:

| Artefact | At rest |
|---|---|
| record file, `[keyLen:4 BE][key][value]` | ciphertext: the key and the value alike |
| record file name | the hex HMAC-SHA-256 of the key under the store's record-name key, sharded two levels deep: without the barrier no name can be computed for a guessed key, and two stores holding the same keys share no name |
| `.qrdb-file-names` | ciphertext: the record-name key, 32 random bytes minted with the store's first write |
| commit journal | ciphertext |
| `.qrdb-file-format` | plaintext, `4/encrypted`: it says how every other file is read, so it is readable before that choice is made, and holds nothing about the data |
| record count and sizes | visible, as Pebble's file count and sizes are |

**Posture is fixed per directory.** The marker records whether the store was
written through the barrier. Opening a `4/plaintext` store with an encryptor,
or a `4/encrypted` store without one, fails with `AtRestMismatchError`
naming both. Pebble's encrypting file system passes a pre-existing plaintext
file through on read; the file engine refuses the whole store instead, so a
store never serves plaintext records beside encrypted ones. A store created
under strategy `none` is `4/encrypted`: the format is the encrypted one and
only the key is credential-free. A store written by another format version
is refused at open; there is no migration code.

**Sealed.** Every record read while the barrier is sealed fails with the
barrier's error, `seal.ErrSealed`, and so does `Exists`: a record's name needs
the record-name key, which is read through the barrier. Once a seal has closed
the barrier's quiesce gate, `New` and every mutation are refused with
`*file.SealedError`, which wraps `quiesce.ErrSealing`: nothing is written, so
a seal never finishes with a write half done.
Once read, the key is held for the engine's life. A store that has never been
written has no key file and so no records; its reads find nothing and mint no
key.

**Re-encryption.** A node encryption migration — `barrier enable-encryption`,
or any recycle of the node's key — moves a `file` node store to the new key
the way it moves a Pebble one: in the same journaled swap. Each record is
read through the old key and written to a sibling store opened under the new
key. The copy is then verified record by record against the source, and the
directories are swapped. A record left under the old key is unreadable once
the old key is gone, so under either `--mechanism` (`swap` or `in-place`) the
copy goes through the file engine itself, record by record.
`NodeStoreMigration.FileStoreDirs` names the stores moved this way on a
standalone node, where the migration provider classifies each node store
directory by its backend. In raft mode `qrdbd` classifies the state machine's
stores the same way, by `sm_type` and `sm_storage`, so `sm_storage: file` is
moved record by record beside the WAL.

**Per backend:**

| Backend | Under the seal |
|---|---|
| `pebble` | every file through the encrypting file system |
| `file` | every record and journal file through the encrypting file system |
| `objstore`, segment layout | the WAL and manifest through the encrypting file system, every bucket object (SSTable) sealed by the encrypting remote with the same barrier |
| `objstore`, one object per key | not reached by the barrier: a node under the seal refuses a database with its own `objstore` block (`database.SealedNodeBackendError`) |
| `memory` | nothing persisted |

### Object storage under Pebble: the segment layout

A standalone node with `storage.backend: objstore`, and a database created with
`backend: objstore` and no `objstore` block of its own, each open the Pebble
engine with its SSTables in the node's go-objstore bucket. It is the `pebble`
engine with one option added (`remotelsm.WithRemote`), not a second key-value
implementation, so the batch, iterator, snapshot and closed-store contracts are
Pebble's.

```
            pebble.PebbleStorage               storage.Storage
              |                |
   local files (FS)      remote.Storage
   WAL, MANIFEST           objstore.EncryptedRemote   seals each object (seal on)
                             objstore.CachedRemote    local copy of each object
                               objstore.Remote        adapter over go-objstore
                                 go-objstore provider: local | memory | s3 | gcs | azure
```

- **Only SSTables are remote.** Every SSTable goes to the bucket
  (`remote.CreateOnSharedAll`). The WAL and MANIFEST stay on the node's disk
  and must be durable there: no replicated log stands behind a standalone
  store. `remotelsm.WithRemote` refuses a configuration that disables the WAL.
- **Object names carry no key.** Pebble names its own objects from a creator
  id and a file number, so no key length or key byte ever reaches a provider.
  The creator id is generated once and kept in the local file
  `QRDB-CREATORID`; one that differs from the id the MANIFEST records is
  refused at open (`*remotelsm.CreatorIDError`).
- **One prefix per store.** No two stores share a prefix, so compaction and
  deletion never cross a store boundary.

| Store | Bucket prefix | Local files |
|---|---|---|
| the standalone node's store | `lsm` | `<dataDir>/objstore-lsm`, cache `<dataDir>/objstore-lsm-cache` |
| an isolated tenant's home on that node | `tenant-homes/<tenant id>` | the same two directories under the tenant's home directory, which is in its volume-pool data root when it has one |
| a database | `db-<instance>` | the same two directories under the database's data directory, beside `QRDB-OBJSTORE-INSTANCE`, which records the instance |

- **Encryption is in the remote, not in the file system.** Pebble never sends
  a remote object through `Options.FS`, so the barrier's encrypting file
  system covers the local files only. `objstore.NewEncryptedRemote` seals each
  whole object with the same barrier. The node's store and a system or
  `prefix` tenant's database are sealed under the node barrier; a
  `barrier`-isolated tenant's under its tenant barrier, never falling back to
  the node key. A sealed barrier refuses the open
  (`lifecycle.ObjstoreBarrierSealedError`), and so does a tenant key that
  cannot be resolved (`lifecycle.ObjstoreTenantKeyError`), before any object
  or file is created.
- **Reads fetch whole objects.** go-objstore has no ranged read, so the first
  read of an object copies it whole into the local cache, and later reads are
  served from there. The cache sits below the encrypting remote, so it holds
  the sealed bytes. It is written through on create, dropped on delete and
  otherwise unbounded: a node that reads everything keeps a copy of everything.
- **Format marker.** `objstore.EnsureLSMFormat` writes `qrdb-objstore-format`,
  version `3`, into an empty bucket. A bucket in the one-object-per-key layout
  (version `2`) is refused (`objstore.FormatVersionMismatchError`), as is a
  non-empty one with no marker (`objstore.LSMFormatMarkerMissingError`). There
  is no migration.
- **The local files are part of the store.** The MANIFEST says which objects
  are live. If the local directory is lost, the objects stay in the bucket but
  cannot be read; a database whose data directory is lost opens empty under a
  new prefix.

A store's provider settings come from the node's `storage.objstore` section; an
unset provider is `local`, in `<dataDir>/objstore`. The archive tiers,
`glacier` and `azurearchive`, are refused before anything is opened: their
retrieval delay is measured in hours, which a read path cannot absorb.

### The objstore engine: encoded object names

This engine stores one object per key. A database with its own `objstore` block
opens it (`objstoredb.Open`), and so does an embedder through the SDK's
`NewObjStoreStorage`. Every `Set` and `Delete` is one provider request, and a
listing costs one entry per key.

A non-empty store with no format marker, or with a marker naming another
version, is refused at open. A storage key is arbitrary bytes, but a
go-objstore provider accepts only a UTF-8 object name of at most 1,024
bytes, free of NUL, control characters, `..` and `//`. A filesystem provider
also limits each path component to 255 bytes. Named verbatim, a binary key,
a key carrying any of those sequences, or a key past those lengths would be
refused by the provider, and a key such as `a/` would name a directory, not
an object. So that every key the rest of qrdb accepts — anything up to the
global 65,535-byte cap (`protocol.MaxClientKeyLength`) — can be stored, every
key is stored under a name derived from it, in one of two forms:

- **Direct**, `k/` + the key's lowercase hex, cut into segments of at most
  128 characters joined by `/`, with `_` appended to the last. Every name
  of this form is a valid object name on every provider, and no component
  exceeds 129 bytes. Hex keeps byte order and keeps prefixes: the hex of a
  byte prefix is a string prefix of the hex of every key it prefixes, so
  `List(prefix)` still narrows on the provider. The `_` terminator means a
  key's object can never share a name with the directory a longer key's
  segments need.
- **Hashed**, `h/` + the lowercase hex SHA-256 of the key, for a key whose
  direct name would exceed the provider's 1,024-byte name limit (keys longer
  than about 500 bytes). This is the file engine's approach above: the
  object's body is a record carrying the key itself,
  `uvarint(len(key)) || key || value`, and every read verifies that the
  stored key hashes to the object's name and equals the key requested
  (`KeyMismatchError`), refusing a truncated or malformed record
  (`RecordCorruptError`). Hashed names cannot narrow a listing, so `List`
  and iteration read every hashed record for its key. That cost falls only
  on keys too long to name directly.

Anything under `k/` or `h/` that is not the canonical name of some key is
not a record — for example, a provider's in-flight temporary file — and
every listing skips it.

**Existing data.** `New` writes a format marker object
(`qrdb-objstore-format`, version `2`) into an empty store, and refuses to
open a store that is not empty and has no marker (`FormatMarkerMissingError`)
or that carries another version (`FormatVersionMismatchError`). A store
written with verbatim object names has no marker, so it is refused at open,
not read with its keys silently missing. There is no migration code: move
the data by reading it out through the binary that wrote it and writing it
in through this one, or start the store empty. The store must be dedicated to the engine:
any object the engine did not write makes an unmarked store non-empty.

**One owner per namespace.** A store opened with `WithOwner` also carries an
owner marker object (`qrdb-objstore-owner`) beside the format marker, written
on the first owned open and holding the owner's name. Each object-storage
database opens its namespace as its own owner and the standalone node's store
as `NodeStoreOwner`, so a second database configured onto the same bucket or
path is refused at open (`NamespaceOwnedError`) instead of reading,
overwriting or reclaiming the first one's objects, and no database opens the
node's store (`NamespaceInUseError`). In one process a namespace is open by
one owner at a time (`NamespaceInUseError`), and a `local` root nested in, or
holding, another open engine's root is refused (`OverlappingRootError`). A
namespace is identified by its provider and location settings in canonical
form (`NamespaceKey`): a symlinked root and its target are one namespace, an
S3 or Azure endpoint is compared in canonical form, and a GCS namespace is its
bucket, not its project. The marker outlives `Reclaim`, so the namespace stays
its owner's through a drop until the database's catalog record is gone; the
drop then gives it up with `ReleaseOwner`, which deletes the marker only when
it names that owner and nothing else remains, and a failed create gives its
claim back with `ReleaseClaim`, which releases the namespace it claimed
whole; a give-back that fails is retried later. An owned open of a namespace
with no owner marker that holds anything besides the format marker is
refused (`UnownedNamespaceError`) and writes nothing: data no owner recorded
is never adopted, so every claim is on an empty namespace and its release
never reclaims data the database did not write. The markers are written
without a conditional put, so the guarantee holds within one process or
cluster: one deployment per bucket or prefix, and no `local` root shared
between nodes.

### Alternatives rejected

- **One engine.** Rejected: memory is required for tests to be fast and
  hermetic; file is required where a real filesystem layout matters; Pebble is
  required for production write throughput.
- **Per-backend tenant isolation, or a key-prefix wrapper.** Rejected: it would
  be reimplemented per backend and get subtly different each time, and a prefix
  is not a cryptographic boundary. Each tenant gets its own database and
  barrier, above this layer.
- **A fatter interface.** Rejected: `storage.Storage` (`Get`, `NewIterator`,
  `Set`, `Delete`, `DeleteRange`, `List`, `Exists`, `Batch`, `Snapshot`,
  `Close`) is what a backend must provide.
  Anything richer (revisions, ranges, transactions) is built above it, which is
  what lets a new backend be small.

For the segment layout:

- **One object per key as the layout.** Rejected: write and listing cost scale
  with the key count. An in-house LSM was rejected as well: qrdb already runs
  and tests Pebble, and a second compaction, manifest and WAL implementation
  buys nothing.
- **Waiting for Pebble to stabilise its remote-storage API, or forking it.**
  Rejected: the surface is marked experimental for the shape of its Go API,
  there is no date for a stable one, and a fork is code qrdb would maintain.
  `go.mod` pins the exact Pebble version instead.
- **A WAL that is not durable on the node, relying on the Raft log, or a remote
  WAL.** Rejected: a standalone store has no log beneath it, one rule for both
  cases is simpler, and Pebble has no remote WAL or MANIFEST.
- **SSTables shared between replicas.** Rejected: replicas would stop being
  independent appliers, which needs a change to the go-quicraft apply model. A
  prefix per store keeps compaction ownership inside one instance.
- **go-objstore's own encryption, or provider server-side encryption alone.**
  Rejected: the first is a second cipher path with its own keys, outside the
  barrier's key custody; the second does not exist on the local and memory
  providers and leaves the data outside the barrier.
- **Migrating the one-object-per-key layout in place, or reading both
  layouts.** Rejected: either keeps the old decoder alive as a compatibility
  surface. Data moves by logical copy or by backup and restore.
- **Caching whole objects as the permanent answer, or calling provider SDKs for
  ranged reads.** Rejected: the first leaves cold reads of large SSTables slow
  and the cache growing with the working set; the second ends go-objstore being
  the only source of backends.
- **Allowing object storage for databases and Raft state machines in one step,
  or for neither.** Rejected: under Raft every replica would write to a bucket
  under load with no tested failover, and allowing neither would leave the
  layout to standalone nodes only.

### The closed engine is part of the interface, not an afterthought

`Close` is one of the interface's methods, so "what happens to a call that
arrives after it" is part of the contract every backend owes — and it is a
contract a **composed** system needs, because the layer that closes the store
and the layer still writing to it are usually different goroutines with
different lifetimes.

One condition, one identity: **`ErrStorageClosed`**. Every backend's refusal
unwraps to it, so a consumer writes one `errors.Is` rather than one branch per
backend, and never a message comparison.

Two design consequences:

- **`Batch()` and `NewIterator()` return a value, not a `(value, error)` pair**,
  so a closed engine cannot refuse them the way `Get` does. Rather than let
  each backend improvise — a live handle over stale state, or one wired to a
  released resource — `pkg/storage` owns the two inert handles all of them
  return, `NewClosedBatch` and `NewClosedIterator`.
- **Ordering `Close` against in-flight work is a per-backend cost, paid where
  it buys something.** A backend whose `Close` releases a resource that panics
  on later use must make its closed check binding rather than advisory; one
  whose `Close` only sets a flag has nothing to order against. PebbleDB is the
  first kind and carries a reader gate; memory, file and objstore are the
  second and do not.

### Alternatives rejected for the closed-store contract

- **Recover the panic at the SDK boundary and convert it.** Rejected: it
  converts a symptom at a layer that cannot tell an orderly shutdown from a
  genuine bug, and every consumer above would inherit the same guesswork. The
  layer holding the resource is the only one that can answer the question, so
  that is where it is answered.
- **Let each consumer match the panic text.** Rejected outright: it turns a
  reworded message in a third-party dependency into a silent crash.

## Volume pools

Volume pools, the named per-node places a tenant's store lives, are their own
feature: [../volume-pools/](../volume-pools/architecture.md). `pkg/volume`
holds the `Registry` of `Provider`s (`NewDirProvider` is the one this repo
ships); `pkg/server/lifecycle.NewVolumeRegistry` builds it.

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| `storage.Storage` interface | `pkg/storage` | go-qrdb |
| The memory, file, pebble and objstore engines | `pkg/storage/{memory,file,pebble,objstore}` | go-qrdb |
| The option that puts Pebble's SSTables on a remote store | `pkg/storage/pebble/remotelsm` | go-qrdb |
| Opening the segment layout for a node, a tenant home and a database | `pkg/server/lifecycle` | go-qrdb |
| `remote.Storage` and the creator id | — | **Pebble v2** |
| Volume registry and providers | `pkg/volume` | go-qrdb |
| Object-storage backends (local, memory, S3, GCS, Azure, Glacier) and the pool primitive | — | **go-objstore** |
| `seal.StorageBackend` shape, reached from a `storage.Storage` through `seal.NewStorageAdapter` | `pkg/seal` | **go-quicraft** |
| State machines composed over these | `pkg/statemachine`, `pkg/engine` | go-qrdb |

## Consumers outside this repo

**go-xkms imports `go-qrdb/pkg/storage` for all storage operations.** A thin
networked adapter in go-xkms (`pkg/storage/qrdb/` there) wraps the go-qrdb SDK
client into the `storage.Storage` interface for distributed mode. That makes the
`storage.Storage` signature a cross-repo contract: changing it is a breaking change for
go-xkms, not only for this repo.

**go-quicbaas configures the object-storage provider per go-objstore
backend**; go-objstore supplies the backends, go-qrdb's storage API is the
seam, and go-qrdb designs no backend of its own. The consumer's reach is
`sdk/go/storage`, in process, with no go-objstore import
([api.md](api.md)):

| Operation | SDK name |
|---|---|
| List the providers this binary opens, with the credential files each reads | `ObjStoreProviders` (`ObjStoreProviderInfo`) |
| Check a provider configuration without opening anything | `CheckObjStoreProvider` |
| Open a provider by name, settings and credential files | `NewObjStoreStorage`, `WithObjStoreCredentialFiles` |
| Read back the provider of an open store | `(*ObjStoreEngine).Provider` |
| Register a provider go-objstore does not ship | `RegisterObjStoreProvider` |

What is refused, and where. `CheckObjStoreProvider`, `NewObjStoreStorage` and
the node's own open share one pre-open check, so each refusal is the same
typed error wherever it is made: an empty provider; an archive tier
(`ObjStoreArchiveTierUnsupportedError`); a credential inline in the settings
(`ObjStoreCredentialSettingError`); a provider this binary does not open
(`ObjStoreUnsupportedProviderError`); a credential file the provider does not
read (`ObjStoreCredentialIgnoredError`); a key file without a secret file
(`ErrObjStoreCredentialKeyWithoutSecret`). A node makes the same refusals
while its configuration loads, for `backup.destination` and for the
`storage.objstore` it opens, as a `config.ValidationError` naming the key
([engineering.md](engineering.md), [cli.md](cli.md)). A missing or unreadable
credential file and settings the backend rejects are refused at open only.

A project above go-quicbaas reaches the provider only through the go-quicbaas
SDK, never through go-qrdb. The consumer's open returns go-qrdb's key-value
`Storage`, not a go-objstore blob interface.

### Alternatives rejected for the provider seam

- **Choosing the provider over the wire, alone or beside the in-process SDK.**
  Rejected: it needs a route that carries a credential on the wire. The REST
  and gRPC database-create requests take no provider settings.
- **Leaving provider discovery to the consumer through go-objstore.** Rejected:
  it would miss the providers registered with go-qrdb and couple the consumer
  to go-objstore.
- **An engine over a go-objstore pool of backends.** Rejected: an engine's data
  must stay on one backend for its life. A pick per open can put the same
  database on another backend and lose it, and pinning the pick makes a
  one-entry pool. Placement across backends is the consumer's.
- **Archive-only backends as stores.** Rejected: a store needs low-latency
  read and write. An archive tier is a backup destination.
- **Creating and deleting buckets from go-qrdb.** Rejected: that is account
  administration at the provider, and it needs a bucket-admin credential.
  The consumer creates the bucket before it hands go-qrdb the settings.
- **Changing settings or the credential on an open engine.** Rejected:
  go-objstore keeps no credential handle, so a change builds a new backend
  anyway, and a live swap adds a concurrency surface to every read and write.
  The consumer closes the engine and opens a new one.
- **A go-qrdb creator type for `RegisterObjStoreProvider`.** Rejected: go-qrdb
  would be defining a backend interface. It takes go-objstore's
  `factory.StorageCreator`.
- **Returning go-objstore's blob interface, or a blob interface of go-qrdb's
  own, from the consumer's open.** Rejected: the first hands the consumer
  go-objstore types; the second is another storage API to design.

## Trust boundaries

- **Tenant isolation is not this layer's job.** An engine does not know about
  tenants; each tenant's engine is its own database behind its own barrier.
- **At-rest encryption is the barrier's job** — see
  [../barrier-seal/](../barrier-seal/). An engine that writes files writes
  them through the file system it is given; under the seal that is the
  barrier's encrypting file system, so the engine holds no key and implements
  no cipher. Engines store what they are given.
- Volume pool paths are filesystem paths on the node; a pool registration is a
  privileged operation.
- **An object-storage credential crosses into go-objstore as a handle, never
  as a value.** Configuration carries only file references
  (`storage.objstore.credentials.{key_file,secret_file}`); a credential in the
  YAML is refused at load. `objstore.New` and `objstore.OpenStore` read each
  owner-only file straight into a go-enclave locked-memory handle through
  `pkg/secure`, pass the handles as go-objstore's `common.Credentials`, and
  destroy them before they return: go-objstore copies the bytes out only
  inside `Credentials.Open`, zeroizes them after configuring the provider, and
  keeps no handle. Every opener goes through one of the two: the node-wide
  store and a database without its own `objstore` block (`OpenStore`, the
  node's credential files; `NewRemote` then gets the opened store and never a
  credential), the backup destination, and the per-database opener
  `objstoredb.Open` for a database's own `objstore` block (`New`, with that
  block's `key_file` and `secret_file`, on create, reopen and the drop's
  reclaim reopen). File
  references were chosen because the alternatives cannot hold this
  credential: an environment variable is readable through `/proc` and lands in
  an unzeroizable Go string, and `pkg/credentials` stores through a
  `StorageBarrier`, which itself needs the storage this credential opens.

## What this feature deliberately does not do

- **No revision history.** That belongs to the MVCC state machine — see
  [../key-value/](../key-value/architecture.md).
- **No cipher of its own.** The barrier supplies the encrypting file system
  and seals the segment layout's bucket objects.
- **No cloud object-storage backends of its own.** Those are go-objstore's, and
  are build-tag gated (`awss3`, `gcpstorage`, `azureblob`, `glacier`,
  `azurearchive`).

## Not built

The SPEC row `object-storage-lsm` is `future`. Of it, main does not have:

- **The segment layout for a database's own `objstore` block.** Such a
  database runs the one-object-per-key engine. Whatever replaces it must keep
  an SDK opener that returns `Storage` on a named provider.
- **Object storage as a Raft state machine's store.** `raft.sm_storage` and a
  database's raft state storage accept `pebble`, `file` and `memory` only.
- **Ranged reads.** They need a ranged read in go-objstore.

The layout's rejected alternatives are under
[Alternatives rejected](#alternatives-rejected).

## Companion documents

- [../01-architecture.md](../01-architecture.md) — the system architecture overview, including the storage layer.
