# Storage Engines — CLI

> **Status: NORMATIVE for shipped behaviour; ADOPTED, not yet
> built, for the "Target design" note below.** · Scope: go-qrdb · Last verified: 2026-10-27

**No dedicated CLI verb group.** Storage engines are a server configuration
concern.

## Selecting an engine — `qrdbd` configuration

```yaml
storage:
  backend: pebble    # pebble | memory | file | objstore
  cache_size: 0        # pebble block cache bytes; 0 = pebble default
  wal_dir: ""          # separate pebble WAL directory; empty = data dir
  max_open_files: 0    # 0 = pebble default
```

An `objstore` backend additionally configures its provider:

```yaml
storage:
  backend: objstore
  objstore:
    provider: s3        # local | memory | s3 | gcs | azure
    settings:
      bucket: "my-bucket"
      region: "us-east-1"
    credentials:        # optional; omit to use the provider's default chain
      key_file: "<install-dir>/secrets/objstore-access-key"
      secret_file: "<install-dir>/secrets/objstore-secret-key"
```

The provider credential is referenced by file, never written into the
configuration. Each file holds one value (a trailing newline is ignored), is a
regular file owned by the `qrdbd` user and has mode `0600` or `0400`;
`secret_file` alone is an account key (Azure). Reference only what the
provider reads: `s3` takes both files, `azure` only `secret_file`, and `gcs`,
`local` and `memory` neither, so a reference the provider would ignore fails
the boot naming the provider and the file. `qrdbd start` also refuses a
credential under `settings` (`secret_key`, `access_key_id`, `account_key`,
`sas_token`, `session_token` and their spellings) or any other key under
`credentials`, and fails the boot naming a file it cannot use; neither error
prints the value. Paths in YAML are taken literally: write the expanded path.

`qrdbd start` checks the provider while the configuration loads, before any
listener, the seal or a store opens, and exits non-zero naming the key:

| Configuration | Refused on |
|---|---|
| `provider` is an archive tier (`glacier`, `azurearchive`) | `<section>.provider` |
| `provider` names a backend this binary does not open (unknown, or a cloud backend its build tags leave out) | `<section>.provider` |
| a credential file the provider does not read | `<section>.credentials.key_file` or `.secret_file` |
| `key_file` without `secret_file` | `<section>.credentials.secret_file` |

`<section>` is `backup.destination` in either mode, and `storage.objstore`
when a standalone node stores through objstore (`storage.backend: objstore`;
no `provider` means `local`). A `storage.objstore` section the node does not
open is refused only for an inline credential. Whether a credential file
exists and whether the backend accepts the settings are still checked when the
store opens.

`storage.backend` has no `qrdb` value: `qrdbd` does not store through another
go-qrdb node.

In raft mode the state machines select their backend separately:

```yaml
raft:
  sm_storage: pebble    # pebble (default) | file | memory
```

Objstore is a snapshot and backup tier and is **refused** as a hot apply path.

`sm_storage` is read by the storage-generic state machines (`sm_type: disk` or
`fast`), which keep their per-replica storage under
`<data-dir>/sm/shard-<S>-replica-<R>`. An embedder's
`node.WithReplicaStorageFactory` opens that per-replica storage in place of
`sm_storage`. Every other state machine carries its own storage and rejects a
non-pebble `sm_storage`. With the seal barrier
enabled, `disk` and `fast` over `pebble` storage are encrypted at rest by the
barrier, like the `pebble` and `mvcc` state machines, and so is `file`
storage: every record and journal file goes through the barrier's encrypting
file system, as the standalone `storage.backend: file` does (see below).
`sm_storage: memory` persists nothing. On every combination the
state machine serves KV, batches, the guarded verbs and transactions; see
[../run-modes/architecture.md](../run-modes/architecture.md#raft--single--or-multi-node).

### At rest under the seal

With `seal.enabled: true`, `pebble` and `file` are encrypted at rest and fail
record reads and writes with the sealed error while sealed; a standalone
node's `objstore` is encrypted at rest too (its local files and every bucket
object), and `memory` keeps nothing at rest. What each leaves on disk is in the table in
[architecture.md](architecture.md#at-rest-encryption-one-mechanism-for-every-on-disk-backend).

The capability report's `unencryptedAtRest` list names each place a sealed
node keeps data unencrypted at rest, and the node logs one warning per entry at
start; no standalone backend currently reports a gap.

A `file` data directory records whether it was written through the barrier. One
written with `seal.enabled: false` is refused at start once the seal is on,
and the reverse, rather than mixing plaintext and ciphertext records. There
is no in-place path from `seal.enabled: false`. See
[user.md](user.md#at-rest-encryption).

`qrdb barrier enable-encryption` (from strategy `none`) re-encrypts a `file`
store, standalone or `raft.sm_storage: file`, record by record under the new
key, as it does a `pebble` store; see
[../barrier-seal/cli.md](../barrier-seal/cli.md#qrdb-barrier-enable-encryption).

## Per-database storage — `qrdb database`

A database's backend is chosen at creation and is visible through the database
verbs:

```bash
qrdb database create app --backend pebble
qrdb database create cache --backend memory
qrdb database create secure --backend raft --data-dir /var/lib/qrdb/secure
qrdb database info app --output json      # reports backend, dataDir
```

A database `qrdbd` provisions at boot from its `databases:` list declares a
`backend: objstore` provider in its own `objstore` block, with the same
`provider`, `settings` and `credentials` keys as `storage.objstore`:

```yaml
databases:
  - name: blobs
    backend: objstore
    objstore:
      provider: s3
      settings:
        bucket: "blobs-bucket"
      credentials:
        key_file: "<install-dir>/secrets/objstore-access-key"
        secret_file: "<install-dir>/secrets/objstore-secret-key"
```

The block is required for `backend: objstore` and refused on any other
backend. A credential under `settings` fails the load naming
`databases[<i>].objstore.settings`, never the value; the database create also
refuses it before anything is written to the catalog. A `local` provider's
`path` is a parent directory: each database keeps its objects in its own
subdirectory under it, `<path>/<name>` for a system-tenant database and
`<path>/tenants.d/<sha256 of the tenant id, hex>/<name>` for a tenant's, so
several databases may name the same `path` (or a symlink or another spelling
of it) and all of them open. What is refused is a shared namespace: two
databases on the same bucket, container or prefix of a cloud provider, or a
database whose directory lies inside another open database's directory.

See [../databases/cli.md](../databases/cli.md).

## Volume pools

The `qrdb` volume pool verbs are documented in
[../volume-pools/cli.md](../volume-pools/cli.md).

## Build-time backend selection

Cloud object-storage backends come from go-objstore and are build-tag gated:

```bash
make build WITH_AWS_S3=1 WITH_GCP_STORAGE=1 \
           WITH_AZURE_BLOB=1 WITH_GLACIER=1 WITH_AZURE_ARCHIVE=1
```

## Parity

Nothing in this feature has a `CommandDefinition`, because storage engines have
no `qrdb` verb. The volume pool verbs are covered in
[../volume-pools/cli.md](../volume-pools/cli.md); the database verbs that select a backend are covered in
[../databases/cli.md](../databases/cli.md).

## Target design: no CLI change

See [architecture.md](architecture.md#target-design-object-storage-lsm-segment-layout).
**Not implemented** — work in progress under the SPEC row `object-storage-lsm`.
The object-storage LSM segment layout adds no `qrdb` verb and no
flag. `qrdb database create ... --backend objstore` is unchanged as a
command; what changes is what the node does when such a database opens. The
proposed configuration is in [engineering.md](engineering.md)'s target
design, not here, because none of it exists yet. `glacier` and
`azurearchive` stay archive destinations reached through `qrdb backup create`
(see [../backup-restore/cli.md](../backup-restore/cli.md)).
