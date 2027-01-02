# Storage Engines — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

**No dedicated CLI verb group.** Storage engines are a server configuration
concern.

## Selecting an engine — `qrdbd` configuration

```yaml
storage:
  backend: pebble    # pebble | memory | file | objstore
  cache_size: 0        # block cache bytes; 0 = 512 MiB
  wal_dir: ""          # separate WAL directory; empty = data dir
  max_open_files: 0    # 0 = 2000
  max_open_homes: 0    # standalone tenant homes open at once; 0 = 128
```

`cache_size`, `wal_dir` and `max_open_files` apply to `pebble` and `objstore`,
which both run the Pebble engine. `max_open_homes` applies to every backend but
`memory`: when every open home is in use, a request to another tenant fails
until one is free. The node keeps its store under
`raft.data_dir`, standalone included, which `qrdbd start --data-dir`
overrides. With neither a configuration file nor the flag it is
`./data/<replica-id>`. A data directory
holds one backend's node store: starting it with another `storage.backend` is
refused, naming both backends, and so is a `wal_dir` inside another backend's
store.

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

`objstore` is **refused** there. These `qrdbd start` flags override the
configuration file:

| Flag | Overrides | Values | Default |
|---|---|---|---|
| `--sm` | `raft.sm_type` | `pebble`, `mvcc`, `memory`, `standard`, `concurrent`, `fast`, `disk`, `highperf`, `regular` | `pebble` |
| `--sm-backend` | `raft.sm_backend` | `standard`, `concurrent`, `fast`, `disk` | none |
| `--sm-storage` | `raft.sm_storage` | `pebble`, `file`, `memory` | `pebble` |

`sm_storage` is read by the storage-generic state machines (`sm_type` or
`sm_backend` set to `disk` or `fast`), which keep their per-replica storage under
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
record reads and writes while sealed; a standalone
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
qrdb database create blobs --backend objstore
qrdb database info app
```

The storage flags of `qrdb database create`:

| Flag | Values | Default |
|---|---|---|
| `--backend` | `pebble`, `memory`, `file`, `raft`, `objstore` | the node's `database_defaults.backend`; else `raft` in raft mode and `pebble` standalone |
| `--data-dir` | a path on the node | chosen by the node |
| `--replicas` | a count; `raft` only | the node's `database_defaults.replicas`; else `1` |
| `--cluster-mode` | `local`, `distributed`; `raft` only | the node's `database_defaults.raft.clusterMode`; else `none`, or `local` for a tenant with `raft` isolation |
| `--state-storage` | `pebble`, `file`, `memory`: the raft group's state storage; `raft` only | the node's `database_defaults.raft.state_storage`; else `pebble` |

`--backend objstore` stores the database in the node's own provider, the one
`storage.objstore` names; no flag names another provider.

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

All are off by default. `WITH_AWS=1` sets both AWS flags, `WITH_AZURE=1` both
Azure flags, and `WITH_GCP=1` the GCP one.

## Parity

Storage engines have no `qrdb` verb, so there is nothing to hold in parity. The volume pool verbs are covered in
[../volume-pools/cli.md](../volume-pools/cli.md); the database verbs that select a backend are covered in
[../databases/cli.md](../databases/cli.md).
