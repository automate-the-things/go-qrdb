# Databases — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb database` (alias `qrdb db`) — create, inspect, list, drop
and reconfigure databases. All verbs accept the root persistent flags documented
in [../key-value/cli.md](../key-value/cli.md#global-flags).

Some verbs and flags exist only in a client built with a tag: `update-sql`,
`update-protocol` and the `create --sql-concurrency` flag need `qrdb_sql`; `update-etcd` and the `create --etcd*`
flags need `qrdb_etcd`.

## `qrdb database create <name>`

There is no `--engine` flag; passing one is an unknown-flag error. Every database serves every compiled-in engine.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--backend` | string | node default (`database_defaults.backend`, else the run mode's) | `pebble \| memory \| file \| raft \| objstore` — see below |
| `--data-dir` | string | — | dedicated data directory; **required for a per-database barrier**. Honoured for the system tenant only |
| `--cluster-mode` | string | unset (node `database_defaults.raft.clusterMode`, else `none`; `local` for a raft-isolated tenant) | `local \| distributed` — **raft backend only** |
| `--replicas` | int | unset (node `database_defaults.replicas`, else `1`) | replication factor — **raft backend only** |
| `--state-storage` | string | unset (node `database_defaults`) | `pebble \| file \| memory` — the Raft group state's store; create records the resolved value |
| `--barrier-enabled` | bool | false | enable a per-database encryption barrier (**non-raft `--data-dir` database, system tenant only**) |
| `--barrier-strategy` | string | `passphrase` | `passphrase \| shamir`; `shamir` splits the root key to the database's enrolled share holders (see [Share-holder verbs](#share-holder-verbs-shamir-database-barrier)) instead of taking a passphrase |
| `--barrier-passphrase` | string | — | passphrase, when strategy is `passphrase` |
| `--barrier-shamir-threshold` | int | — | quorum threshold, when strategy is `shamir` |
| `--barrier-shamir-total` | int | — | total share count, when strategy is `shamir` |
| `--etcd` | bool | false | enable the etcd wire protocol (`qrdb_etcd` build) |
| `--etcd-listen-addr` | string | `localhost:2379` | etcd listen address (`qrdb_etcd` build) |
| `--etcd-advertise-urls` | strings | — | advertised etcd client URLs (`qrdb_etcd` build) |
| `--sql-concurrency` | string | unset (server applies `optimistic`) | `optimistic \| pessimistic` — the database's SQL concurrency mode (`qrdb_sql` build) |

```bash
qrdb database create app
qrdb database create billing --backend raft --replicas 3 --cluster-mode distributed
qrdb database create secure --data-dir <install-dir>/secure \
     --barrier-enabled --barrier-strategy passphrase --barrier-passphrase "$PASSPHRASE"
qrdb database create k8s --backend raft --etcd --etcd-listen-addr :2379
```

**A barrier must be on the data path.** `--barrier-enabled` is accepted only on
a non-raft database with an explicit `--data-dir`, which only the system tenant
can set. It is **rejected**, not warned about, on a database sharing the default
store (`SharedStoreBarrierUnsupportedError`), on a `--backend raft` database and
on any database of a volume- or raft-isolated tenant
(`BarrierOffDataPathError`): each is served from a store the barrier would not
wrap. Both refusals are `422` / `FAILED_PRECONDITION`.

**Node defaults.** The configuration file's `databases` and `database_defaults`
keys are in
[../12-configuration.md](../12-configuration.md#database_defaults).

**Reserved names.** `wal`, `nodehost` and `__home` (in any case) name node
state and are refused for every database.

**Where the data lives.** `--backend raft` gives the database its own Raft
group, and `--backend objstore` its own object store. Any other backend is
recorded, and the data goes to the node's shared store, unless the database has
a barrier over its own `--data-dir`. A volume- or raft-isolated tenant's
databases are always served from the tenant's own store.

`--backend objstore` is refused for a volume- or raft-isolated tenant. It keeps
its store in the node's bucket, unless its node-config entry carries an
`objstore` block (`databases[].objstore`, see
[../storage-engines/cli.md](../storage-engines/cli.md)) naming a provider of
its own. See [architecture.md](architecture.md) "Current state".

`--etcd` is refused on any backend but `raft`
(`EtcdRequiresRaftBackendError`).

## `qrdb database info <name>` / `list`

Show details, or list every database. No flags beyond the persistent set.
`list` prints the columns `NAME`, `BACKEND`, `STATUS` and `PROTOCOLS`.

```bash
qrdb database info billing --output json
qrdb db list
```

## `qrdb database drop <name>`

Drop a database and delete all of its data. **Irreversible.** No flags.

```bash
qrdb database drop scratch
```

"All of its data" means every key, collection, document, table, row,
secondary index, sequence and vector namespace the database owns — not only
the directory that holds its configuration. The name is released last, so:

- **A drop that fails before it starts to reclaim data has removed nothing.**
  Re-issue it.
- **A drop that fails while it reclaims data, or is interrupted there, leaves
  the database in place and possibly emptier.** Data is deleted in steps, and
  a step already done is not undone. Re-issue it; the second drop finishes the
  first.
- **A drop that fails AFTER its data is reclaimed — removing its verifiable
  logs or its objects, closing its backend or removing its directory — leaves
  the database fenced, not gone: emptied of its data, still unresolvable to
  ordinary operations, still occupying its name.** Re-issuing it finishes the
  remaining steps.
- **A name reused after a successful drop starts empty.** It inherits nothing
  from the database that held it.
- **A write already on its way when the drop starts is refused, not lost into
  the dropped database.** A key, document, row, index or time-series write
  delayed past the drop gets "database is being dropped" and stores nothing,
  however long it was delayed. Vector writes are the exception: they are
  checked just before they are written, not refused by the store.
- **A dropped database is not found.** Once the drop has finished, every node
  answers a command naming it with "database not found", whichever node ran
  the drop.
- **The default database (`system`) cannot be dropped.** The command is
  refused before anything is touched.

## `qrdb database scale <name>`

Change the replication factor of an existing **dedicated-raft** database, adding
or removing voting replicas without recreating it.

| Flag | Type | Required |
|---|---|---|
| `--replicas` | int | yes — target factor, must be ≥ 1 |

```bash
qrdb database scale billing --replicas 5
```

Only a tenant's database can be scaled: a call made as the system tenant is
refused. So is a database that was not created with `--cluster-mode distributed`.

## Barrier verbs

### `qrdb database barrier-status <name>`

Show the database's encryption-barrier status. No flags.

### `qrdb database seal <name>`

Seal the database's barrier. Data becomes unreadable until unsealed. No flags.

### `qrdb database unseal <name>`

| Flag | Type | Required |
|---|---|---|
| `--secret` | string | no — unseal secret for the database barrier; the CLI does not enforce it and sends an empty secret to the server as is |

```bash
qrdb database barrier-status secure
qrdb database seal secure
qrdb database unseal secure --secret "$SECRET"
```

### `qrdb database update-barrier <name>`

| Flag | Type | Meaning |
|---|---|---|
| `--enabled` | bool | enable the encryption barrier |
| `--disabled` | bool | disable it; not allowed together with `--enabled` |

A barrier is chosen at create, and this verb cannot turn one on or off.
Enabling one where there is none, or disabling an active one, is refused with
`BarrierMigrationNotSupportedError`; enabling one on a database whose store a
barrier would not wrap is refused as at create.

With neither flag the call asks for a disabled barrier.

One of the two is required; a call with neither is refused.

## Configuration verbs

### `qrdb database update-protocol <name>`

Needs a `qrdb_sql` build.

| Flag | Type | Meaning |
|---|---|---|
| `--mysql` | bool | enable the MySQL wire protocol |
| `--postgresql` | bool | enable the PostgreSQL wire protocol |

Sets both protocols at once: a flag left out turns that protocol off. The etcd
setting is not touched, and a running etcd listener keeps running; change it
with [`update-etcd`](#qrdb-database-update-etcd-name).

Each flag needs its protocol compiled in (`qrdb_mysql`, `qrdb_pgsql`).

### `qrdb database update-sql <name>`

Needs a `qrdb_sql` build.

| Flag | Type | Meaning |
|---|---|---|
| `--concurrency` | string | required: `optimistic \| pessimistic` — the database's default SQL concurrency mode |

`qrdb database create` takes the same setting as `--sql-concurrency`. See
[../row-locking/cli.md](../row-locking/cli.md).

### `qrdb database update-compaction <name>`

Set the database's scheduled-compaction policy. Off unless set; requires
`mvcc:compact`, and only the tenant that owns the database may set it.

| Flag | Type | Meaning |
|---|---|---|
| `--mode` | string | `off \| revision \| period` (required) |
| `--retain-revisions` | int | `revision` mode: keep the last N revisions |
| `--retain-period` | duration | `period` mode: keep history newer than this (>= `1s`) |

```bash
qrdb database update-compaction events --mode revision --retain-revisions 100000
qrdb database update-compaction audit --mode period --retain-period 720h
qrdb database update-compaction events --mode off
```

`qrdb database create` does not take a policy: setting one is compacting, and
create is a different permission. The policy is stored in the database's own
replicated store, so it applies on every node and survives a leader change, a
restart and a backup; `qrdb database info` shows it.

### `qrdb database update-etcd <name>`

Needs a `qrdb_etcd` build.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--enabled` / `--disabled` | bool | — | turn the etcd protocol on or off; the two exclude each other |
| `--listen-addr` | string | — | etcd listen address |
| `--advertise-urls` | strings | — | advertised client URLs |

```bash
qrdb database update-etcd k8s --enabled --listen-addr :2379
qrdb database update-etcd k8s --disabled
```

One of `--enabled` and `--disabled` is required; a call with neither is
refused. The call replaces the whole etcd setting. `--enabled` without
`--listen-addr` is refused by the server and the stored setting stays;
`--disabled` without an address clears the stored address and URLs, so name
them again when you enable etcd.

Sets the etcd setting alone; the MySQL and PostgreSQL settings stay as they
were. Change those with
[`update-protocol`](#qrdb-database-update-protocol-name).

### `qrdb database update-raft <name>`

| Flag | Type | Meaning |
|---|---|---|
| `--cluster-mode` | string | `none \| local \| distributed`; needed on every call, an empty mode is refused |
| `--replica-id` | uint64 | raft replica ID |
| `--raft-address` | string | raft address, `host:port` |

Only a `--backend raft` database takes a Raft configuration; any other is
refused with `RaftOptionsRequireRaftBackendError`. The call replaces the
database's Raft settings: a flag left out clears its field, and peers and
discovery settings made through an SDK or the API are removed, their secrets
too. The shard ID and the state
storage are fixed at create.

### `qrdb database update-connection <name>`

For a database backed by a remote node. The connection is recorded and never
used — no remote proxy is constructed.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--address` | string | — | remote database address, `host:port` |
| `--conn-transport` | string | `tcp` | `tcp \| quic` |
| `--conn-ca-file` | string | — | connection TLS CA certificate |
| `--conn-cert-file` | string | — | connection TLS client certificate |
| `--conn-key-file` | string | — | connection TLS client key |

## Scoping data-plane commands

The root `--database` flag scopes every data-plane verb:

```bash
qrdb --database billing kv list invoices/
qrdb --database billing sql query "SELECT * FROM kv"
```

Absent, the server's default database (`system`) is used.

## Share-holder verbs (Shamir database barrier)

The same verbs and flags as the tenant forms in
[../shamir-custody/cli.md](../shamir-custody/cli.md), taking `--database <name>`
in place of `--tenant-id`; rekey and revocation are authorized by RBAC and take
no `--so-pin-file`. The database is resolved in the caller's tenant.

```bash
qrdb database create vault --backend file --data-dir <install-dir>/vault \
     --barrier-enabled --barrier-strategy shamir \
     --barrier-shamir-threshold 2 --barrier-shamir-total 3
qrdb database barrier-officer register --database vault --username alice \
     --role so --csr-file alice.csr
qrdb database barrier-officer list --database vault
qrdb database barrier-officer unenrol --database vault --username carol   # before init only
qrdb database barrier-init-shamir --database vault --policy designated
qrdb database barrier-officer claim --database vault --username alice \
     --key alice.key --out alice.envelope
qrdb database barrier-quorum submit --database vault --op unseal \
     --username alice --key alice.key --envelope alice.envelope
qrdb database barrier-rekey --database vault --threshold 2
qrdb database barrier-officer revoke --database vault --username bob --threshold 2
```

| Verb | Does |
|---|---|
| `barrier-officer register\|list\|claim\|claim-begin\|claim-complete\|revoke` | Enrol, list, claim (whole handshake or split), revoke |
| `barrier-officer unenrol` | Remove a holder before the custody is initialized: it holds no share, so no quorum is needed. Refused once initialized; revoke instead |
| `barrier-init-shamir` | Split the key at the M-of-N the create fixed (`--barrier-shamir-threshold` of `--barrier-shamir-total`); exactly that many holders must be enrolled. `--policy` is `designated` (default) or `any-enrolled` |
| `barrier-quorum begin\|submit` | A holder's factor challenge and share submission; `--op` is `unseal`, `seal`, `root-token` or `rekey`. A database barrier has no recovery domain, so `recover` is refused |
| `barrier-rekey` | Open a rekey round; `--threshold` is required |

`register` prints the CA-issued certificate (`--output json` for
`cert_pem`). `claim` needs the connection to present the holder's certificate;
in process (the embedded profile) the claim is bound to the enrolled
certificate by the holder's signature over the share-claim message for the
server's nonce instead.
`qrdb database unseal` with `--secret` and `qrdb database seal` are refused for
a Shamir database barrier; its holders unseal and seal it with
`barrier-quorum submit --op unseal|seal`.

## `qrdb vlog`

Verifiable logs of the database `--database` selects, in a client built with
them (`qrdb_vlog`). Every verb but `list` requires `--log <name>`.

| Verb | Flags |
|---|---|
| `create` | `--origin` (the checkpoint's origin line; the server refuses an empty one), `--signing-key-type` (`ed25519 \| ecdsa-p256-sha256`, none when empty), `--verifier-key` (repeatable), `--allow-expire-bodies` (default false) |
| `list` | — |
| `append` | `--entry` (required, repeatable, in order) |
| `get` | `--from` (default 0), `--limit` (default 0, the server's default) |
| `head` | — |
| `prove-inclusion` | `--index` (default 0), `--size` (required) |
| `prove-consistency` | `--size1`, `--size2` (both required) |
| `sign-head` | — |
| `rotate-key` | `--signing-key-type` (default `ed25519`) |
| `expire` | `--cutoff` (required): entries before this index lose their bodies |

See [user.md](user.md#common-tasks) for examples.

## Integration tests

`make integration-test-databases` drives these verbs through the `qrdb` CLI
(`test/integration/database_lifecycle_cli_test.go`,
`database_barrier_cli_test.go`, `database_barrier_holders_cli_test.go`); the
`_PerProtocol` and `_AllTransports` tests run each verb on every transport.
`test/integration/COVERAGE.md` records what is not covered.
