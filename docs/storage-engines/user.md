# Storage Engines — User Guide

> **Status: NORMATIVE for shipped behaviour; ADOPTED, not yet
> built, for the "Target design" note below.** · Scope: go-qrdb · Last verified: 2026-10-27

Test reference: `make integration-test-storage-engines`; coverage row: `test/integration/COVERAGE.md` `[storage-engines](../../docs/storage-engines/)`.

Storage engines decide where bytes land. Most of the time you choose one once,
in the server config or when creating a database, and never think about it
again.

## Prerequisites

Storage engine selection is a **server** decision, made in `qrdbd`'s config or
at database creation. There is no client verb for it.

## Choosing an engine

| Backend | Pick it when | Notes |
|---|---|---|
| `pebble` (default) | production, anything durable and large | LSM store; the right default |
| `file` | small metadata sets, or when a real filesystem layout matters | durable: atomic writes plus a replayed commit journal; encrypted at rest under the seal, like `pebble` |
| `memory` | tests, caches, anything disposable | nothing survives a restart |
| `objstore` | snapshot/backup/archive tiers | go-objstore backend; not a hot apply path |

```yaml
storage:
  backend: pebble
  cache_size: 0
  wal_dir: ""
  max_open_files: 0
```

Backups to object storage do not use a storage backend: they use
`backup.destination` (see [../backup-restore/user.md](../backup-restore/user.md#backups-on-object-storage)).

An `objstore` backend's cloud credential is never written into the YAML. Put
the access key ID and the secret in two files only the `qrdbd` user can read
(`chmod 600`) and reference them under `storage.objstore.credentials` as
`key_file` and `secret_file` ([cli.md](cli.md#selecting-an-engine--qrdbd-configuration));
leave both out to use the provider's default chain (instance role, workload
identity). `qrdbd` reads the files into locked memory at open and wipes them
once the provider is configured. A credential pasted under `settings` stops
`qrdbd start` with an error naming the key, not the value. Reference only what
the provider reads: `s3` takes both files, `azure` only `secret_file` (the
account key), and `gcs`, `local` and `memory` neither — `gcs` authenticates
through Google application default credentials. A reference the provider
would ignore stops the open with an error naming the provider and the file,
rather than letting the store open under the host's ambient identity.

**There is no `qrdb` storage backend here.** `qrdbd` does not store through
another go-qrdb node.

In raft mode the state machines pick their own backend:

```yaml
raft:
  sm_storage: pebble    # pebble (default) | file | memory
```

### Sharing a `file` directory between processes

More than one process may open the same `file` data directory — an application
embedding a library and a daemon that serve the same data, for instance. Writes
are serialized across them by an advisory lock on `.qrdb-file-lock` in the
directory, and the guarded writes (`SaveIfAbsent`, `CompareAndSwap`,
`CompareAndDelete`) stay atomic: of two processes racing the same swap, exactly
one wins. Keep the directory on a local filesystem (the lock is not dependable
over NFS), and leave `.qrdb-file-lock` in place. A process that crashes releases
the lock; nothing needs cleaning up.

## Per-database storage

Each database chooses its own backend at creation:

```bash
qrdb database create app    --backend pebble
qrdb database create cache  --backend memory
qrdb database create secure --backend raft --data-dir /var/lib/qrdb/secure
qrdb database info app --output json      # shows backend, dataDir
```

This is fixed at creation. Changing it means a new database and a data
migration.

## At-rest encryption

With the seal enabled, the barrier encrypts what each backend leaves on disk.
`pebble`, `file` and a standalone node's `objstore` are encrypted at rest;
`memory` keeps nothing at rest. What each one still leaves visible on disk
is in the table in
[architecture.md](architecture.md#at-rest-encryption-one-mechanism-for-every-on-disk-backend).

**While the barrier is sealed** a `pebble` or `file` store opens, but every read
and write fails with the typed sealed error (`errors.Is(err, sdk.ErrSealed)`
in Go; `503` / `Unavailable` over the wire) until it is unsealed. No record is
served from a store whose key is not available.

**Enabling encryption re-encrypts a `file` store.** `qrdb barrier
enable-encryption` moves a node from strategy `none` to a keyed strategy and
copies every `file` store under the new key, record by record, verifies it and
swaps it in, exactly as it does a `pebble` store. That covers the standalone
`storage.backend: file` store and, in raft mode, `raft.sm_storage: file`. If
the copy does not match, nothing is swapped and the store stays under the old
key. See
[../barrier-seal/user.md](../barrier-seal/user.md).

**A `file` store written with the seal off cannot be opened with it on**, nor
the reverse; the daemon refuses it at start rather than serve plaintext
records beside encrypted ones. Move such data through backup and restore into
a node started with the seal on — see
[../barrier-seal/user.md](../barrier-seal/user.md#running-with-no-barrier-at-all).

## Tenant isolation

You do not configure this at the storage layer. Every tenant has its own
database behind its own barrier, on whichever backend you choose; no key prefix
is involved. See [../seal/multi-tenant.md](../seal/multi-tenant.md).

## Volume pools

A volume pool is a named set of local filesystem paths a database or tenant can
draw a dedicated store from. See [../volume-pools/user.md](../volume-pools/user.md).

## Troubleshooting

**The daemon refused `raft.sm_storage`.** Objstore is a snapshot and backup
tier and is refused as a hot apply path. Use `pebble`, `file` or `memory`. Note
also that `sm_storage` applies only to `sm_type: disk` and `fast`: every other
state machine carries its own storage and rejects a non-pebble `sm_storage`.

**Everything vanished after a restart.** The engine is `memory`. That is what it
does.

**A `file` store refused to open, saying it "was written plaintext and cannot
be opened encrypted"** (or the reverse). The data directory was written with
the seal in the other state. See "At-rest encryption" above; the engine
refuses rather than mix the two.

**A `file` store refused to open, saying its format version does not match
this build's.** A non-empty directory with no format marker, or with a marker
naming another version, is refused. Start the store in an empty directory: a
raft replica rebuilds from the cluster over raft's restore. A `file`-backed
backup in another format version is refused the same way; see [../backup-restore/user.md](../backup-restore/user.md).

**The server would not start, complaining about a directory.** Backing
directories are opened at startup, not lazily at first write, so a permissions
or path problem shows up immediately rather than at the first busy moment.

**An objstore backend refused to open with "carries no qrdb-objstore-format
marker".** The bucket or directory already holds objects that this
engine's layout did not write. The engine refuses a foreign layout rather
than read it with keys missing; there is no in-place migration. Point the
backend at an empty bucket or directory, or start empty. Give the engine a
bucket or prefix of its own: any object it did not write causes the same
refusal.

**A database refused to open with "namespace is owned by" or "namespace is
in use by owner".** Each object-storage database owns its bucket, prefix
or directory: the first database opened there records itself in the
`qrdb-objstore-owner` marker, and any other database pointed at the same
place — including through another spelling of the same endpoint, or the
node's own `storage.backend` bucket — is refused, as is a database whose
directory lies inside another open database's directory. For the `local`
provider the place is the database's own directory under the configured
`path` (`<path>/<name>`, or `<path>/tenants.d/<tenant hash>/<name>` for a
tenant's database), so databases sharing one `path` do not collide. Give each
database a bucket, container or prefix of its own. A dropped database's
location is reusable once the drop has released it; if that release failed
(the node logs "database dropped; object-storage namespace not released"),
the node retries it at its next start and before the next object-storage
database is created, so the place frees up without operator action.

**A database refused to open with "holds N object(s) and no owner
marker".** The bucket, prefix or directory already holds data that no
database recorded as its own, so the database is not created on it: qrdb
never adopts data it did not write, and the refusal writes and deletes
nothing there. Point the database at an empty place (one holding only the
`qrdb-objstore-format` marker counts as empty), or empty this one first.

**One process or cluster per bucket or prefix.** The owner marker keeps two
databases of one node, or of one cluster, apart, but two separate processes
or clusters opening the same place at the same moment are not told apart:
the providers offer no conditional write. Give each qrdb deployment buckets
or prefixes of its own, and never point two nodes' `local` provider `path`
at one shared directory.

**You want an S3 or GCS backend.** Those come from go-objstore and are
build-tag gated — rebuild with `WITH_AWS_S3=1`, `WITH_GCP_STORAGE=1` and so on.
They are a snapshot and archive tier, not a hot path.

**A write failed while the node was shutting down.** That is a closed store,
not a fault: the node released its storage while your call was in flight. Match
it in code rather than reading the message —

```go
if err := kv.Put(ctx, key, value); err != nil && sdk.IsStorageClosed(err) {
	return nil // the node is going down; conclude and let a restart resume
}
```

Over a network transport you see gRPC `Unavailable` or HTTP `503` instead of
the typed value, which means the same thing: retry, or try another node.

**You want to change a database's backend.** Not possible in place. Create a new
database and migrate — see [../backup-restore/user.md](../backup-restore/user.md).

## Target design: `objstore` as an LSM in a bucket

See [architecture.md](architecture.md#target-design-object-storage-lsm-segment-layout)
for the full design. Part of it is shipped for a standalone node; the rest is
not built yet.

Shipped: a standalone node with `storage.backend: objstore` runs the same
sorted-segment layout the `pebble` engine uses, with the segments (SSTables)
in the object-storage bucket under the prefix `lsm`:

- The WAL and manifest stay in a small local directory,
  `<dataDir>/objstore-lsm`, and a read cache in `<dataDir>/objstore-lsm-cache`;
  object storage holds the *bulk* of the data, not every byte on the node.
- With the seal enabled, the local files and every bucket object are
  encrypted under the seal barrier.
- A store written by the earlier one-object-per-key `objstore` layout is
  refused at open. Backup and restore does not apply here: it is Raft mode
  only ([../backup-restore/user.md](../backup-restore/user.md)), and these
  stores are standalone. Move the data by a logical export with the previous
  release: run that release over the old bucket and read the data out with
  `qrdb kv range` (SQL data with SQL), then start this release on an empty
  bucket and data directory and write the data back with `qrdb kv put` (SQL
  data with SQL). See [../key-value/user.md](../key-value/user.md).

A database whose node-config entry carries its own `objstore` block opens
instead on the earlier one-object-per-key engine, from that block's provider
settings and credential files (see [../databases/user.md](../databases/user.md));
a node running under the seal refuses such a database. Not built yet: moving a
database's own `objstore` block to the segment layout.

Shipped: a database created with `backend: objstore` (`qrdb database create
<name> --backend objstore`) keeps its durable data in the node's object-storage
bucket, the one the node's `storage.objstore` section names (a local
directory, `<dataDir>/objstore`, when no provider is set):

- Pick it when you want a database's data in S3, GCS, Azure or a local
  object-store directory, with capacity not bounded by the node's disk.
- Each database's objects sit under a prefix of their own, `db-<instance>`.
  The instance is recorded in `QRDB-OBJSTORE-INSTANCE` in the database's data
  directory, beside its WAL and manifest (`objstore-lsm`) and read cache
  (`objstore-lsm-cache`). No tenant, database name or key appears in an object
  name.
- With the seal enabled, its objects and local files are encrypted under the
  seal barrier; a database barrier encrypts values above that, as for
  `pebble`.
- Dropping the database deletes its objects, then its local files. If the
  provider is unreachable or refuses a delete, the drop fails and the
  database stays fenced, also after a restart, until you retry the drop.
- In a bucket that keeps versions, a drop deletes the current objects and the
  provider keeps the earlier versions. qrdb never removes an earlier version.
  Set a lifecycle rule on the bucket that expires noncurrent versions after
  the time you want to keep them. The same holds for a database with its own
  `objstore` block.
- Any isolated tenant, the system tenant included, may create one: a
  barrier-isolated tenant's database keeps its objects in the same node
  bucket, under a prefix of its own. A node has one object-storage provider,
  the one its `storage.objstore` section names; a tenant cannot name another.
- A volume- or raft-isolated tenant is refused one with
  `BackendIsolationConflictError`: every database of such a tenant is served
  from the tenant's own store, so the bucket would hold none of its data.
- If the database's data directory is lost, the database opens empty under a
  new prefix; the old objects stay in the bucket, unreadable without the lost
  manifest, until you delete them.
- If a node finds that a database's catalog record is gone, for example after
  the catalog was restored to an earlier state, it closes the database and
  removes its data directory, but deletes no object. It logs the warning
  "released database's provider objects kept: release deletes no object" with
  `provider=node`, the tenant, database and incarnation, and `prefix`, the
  bucket prefix the objects stay under. Delete that prefix yourself once you
  are sure the data is not wanted. If the prefix cannot be read, the warning
  says so instead. If a `local` bucket is inside that data directory, the
  bucket stays and the node logs that it kept the directory in part.
- `glacier` and `azurearchive` remain backup and archive destinations reached
  through `qrdb backup create`, never a live `objstore` provider: their
  retrieval delays are measured in hours.
- A Raft mode still refuses `objstore` as the state machine's hot apply path
  (`raft.sm_storage`); that is a later, separately gated phase.
