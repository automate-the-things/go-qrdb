# Databases — User Guide

> **Status: NORMATIVE for shipped behaviour; APPROVED, not yet implemented, for the target design** ·
> Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.
>
> "Coming change" sections describe the multi-model database design in
> [architecture.md](architecture.md). It is approved and not yet implemented.

Test reference: `make integration-test-databases`; coverage row: `test/integration/COVERAGE.md` `[databases](../../docs/databases/)`.

A database is a container inside your tenant with its own storage,
replication, wire protocols and — if you want one — its own encryption key.

## Prerequisites

A reachable server, client certificates, and the `databases:*` permissions.
Creating a Raft-backed or volume-isolated database needs an extra grant
(`databases:create_raft`, `databases:create_volume`) on top of
`databases:create`. A database barrier's secret, unseal key or share goes only
over TLS: on a connection without it, the Unix socket included, the call is
refused with `BarrierSecretRequiresTLSError` before anything is sent.

## First run

```bash
qrdb database create app
qrdb database list
qrdb --database app kv put hello world
```

The root `--database` flag scopes data-plane commands. Without it you are
talking to the server's default database, `system`.

Database names belong to your tenant. Another tenant can have a database
called `app` too: yours and theirs are separate databases, and neither tenant
can see, reach or learn of the other's.

## Choosing a backend

**There is no engine to choose.** There is no `--engine` flag; passing one is
an unknown-flag error. Every database stores keys, SQL tables,
collections, secondary indexes, vectors, time series, leases and watches, as
far as your server build includes them.

You pick the backend at creation and cannot change it afterwards.

| Backend | What you get | Pick it when |
|---|---|---|
| `pebble` (default) | local durable store | single-node workloads, development |
| `memory` | nothing survives a restart | tests, caches |
| `file` | filesystem-mapped store | small metadata sets |
| `raft` | its own Raft group, replicated | you need replication or etcd |

**In a cluster, a non-raft database lives on the node that created it.** You
can still reach it through any node. That node sends the request to the owner
and returns the owner's answer. `qrdb database list` shows the database on every
node, with status `remote` on the nodes that do not hold it. While the owner
is down, the database is unavailable. This holds for `pebble`, `memory`,
`file` and `objstore` databases.

**Know what the backend does today.** For most databases the backend you choose
is recorded but is not where the data goes: the tenant's isolation mode and the
server's own settings decide that. Vector data from every database on a node
goes to one node-local store. The design below fixes both. An `objstore`
database keeps its store in the node's object-storage bucket
([../storage-engines/user.md](../storage-engines/user.md)), the node's one
object-storage provider, unless its node-config entry carries an `objstore`
block naming a provider of its own
([../storage-engines/cli.md](../storage-engines/cli.md)). Any isolated tenant,
the system tenant included, may create one, except a volume- or raft-isolated
tenant, whose databases are all served from the tenant's own store.

### Coming change: every database is multi-model

- **The backend you choose is where all of it lives** — vectors and time series
  included, and on every tenant isolation level.

| Backend | What you get | Pick it when |
|---|---|---|
| `raft` | its own Raft group, replicated across the cluster | anything you cannot afford to lose to one node |
| `pebble` | a durable store on one node | single-node deployments, or data you can rebuild |
| `file` | a store of plain files on one node | small data sets you want to inspect with ordinary tools |
| `objstore` | an object store (local directory, S3, GCS, Azure…) | large, cold data where object-store durability is what you want |
| `memory` | nothing survives a restart | tests and caches |

If you leave `--backend` out, the server's default is used: replicated `raft`
on a cluster and `pebble` on a standalone node, unless your operator sets a
different one. `qrdb database info <name>` shows where a
database actually lives.

## Common tasks

**Create a replicated database.**

```bash
qrdb database create billing --backend raft --replicas 3 --cluster-mode distributed
```

**Change the replication factor later** — no recreation, no data move on your
part.

```bash
qrdb database scale billing --replicas 5
```

**Give a database its own encryption key.** A per-database barrier is accepted
only where it wraps the store the database is actually served from: a non-raft
database with an explicit `--data-dir`, created by the system tenant (an
operator). Anywhere else it is refused, because the data would live somewhere
the barrier does not reach and sealing it would protect nothing:

- a `--backend raft` database is served from its Raft group;
- every database of a volume- or raft-isolated tenant is served from that
  tenant's own store, which the tenant's barrier already encrypts;
- a non-system tenant's `--data-dir` is ignored, so its databases share the
  default store.

A non-system tenant therefore cannot create a per-database barrier at all.

```bash
qrdb database create secure --data-dir <install-dir>/secure \
     --barrier-enabled --barrier-strategy passphrase --barrier-passphrase "$PASSPHRASE"
```

**Split a database's key between people.** A database barrier can be held
M-of-N by share holders instead of a passphrase — the same share holders as
the server's barrier, enrolled for this database alone. Create the database
with a Shamir barrier and a data directory; it stays sealed until custody is
initialized. Enrol exactly as many holders as there will be shares (each from
a CSR they generated themselves; the server refuses one more until custody is
initialized), initialize, and have every holder claim
their envelope with the CLI or the desktop app, never in the browser. From
then on M holders unseal it with `barrier-quorum submit`; rekey and
revocation work as they do for a tenant barrier. The web UI's and the desktop
app's database wizard does the create, the enrolment and the initialization;
the claims and the unseal stay with the holders.

**Seal and unseal it.**

```bash
qrdb database barrier-status secure
qrdb database seal secure
qrdb database unseal secure --secret "$SECRET"
```

**Turn on SQL wire protocols for one database.**

```bash
qrdb database update-protocol app --postgresql
```

**Make a database look like etcd.** The node must run in raft mode; a
standalone node refuses the etcd protocol.

```bash
qrdb database create k8s --backend raft --etcd --etcd-listen-addr :2379
```

**Inspect what you have.**

```bash
qrdb database info billing --output json
qrdb db list
```

**Delete one.** Everything in it goes, permanently — keys, collections,
documents, tables, rows, indexes and vector namespaces alike.

```bash
qrdb database drop scratch
```

Creating a database under a name you dropped gives you an empty one. It does
not pick up anything the old database left — including writes that were still
in flight when the drop began: those are refused with "database is being
dropped" rather than stored. Once the drop has finished, a request naming the
database gets "database not found" from every node: it no longer exists.

The default database, `system`, cannot be dropped.

**Keep a database's revision history bounded.** A database keeps every
revision until you compact it, and nothing compacts it unless you say so. Set
a policy and the node compacts it for you:

```bash
qrdb database update-compaction events --mode revision --retain-revisions 100000
qrdb database update-compaction audit --mode period --retain-period 720h
qrdb database info events --output json   # "compaction" shows the policy
qrdb database update-compaction events --mode off
```

Setting a policy needs `mvcc:compact`, and only the tenant that owns the
database may set one. As-of reads, watch replays and restores below what the
policy keeps fail afterwards -- that history is gone.

**A policy belongs to the database, not to a node.** It is stored in the
database's own replicated store, so every replica holds it and whichever node
currently leads the database's group runs it. If that node goes down, the new
leader carries on with the same policy and the samples already taken -- a
`period` policy's clock does not start over -- and a backup of the database
carries the policy with the data. A standalone node keeps it across restarts
the same way.

**A `period` policy needs one full period first.** After you set a period
policy, nothing is compacted until the database has been watched for one whole
period. Leader changes and restarts do not reset that wait.

**Dropping a database removes its policy.** A database created again under the
same name starts with no policy.

**Keep a verifiable log.** A verifiable log is an append-only list of entries
in a database, kept as an RFC 9162 Merkle tree: anyone holding a head can check
that an entry is in it, and that a later head extends an earlier one, without
trusting the server. A signed head is a C2SP checkpoint. The `qrdb vlog`
commands are in a client built with verifiable logs (the default build), and
the root `--database` flag picks the database:

```bash
qrdb vlog create --log releases --origin db.example.com/releases --signing-key-type ed25519
qrdb vlog append --log releases --entry "v1.0.0 sha256:..." --entry "v1.0.1 sha256:..."
qrdb vlog get --log releases --from 0 --limit 100
qrdb vlog head --log releases
qrdb vlog prove-inclusion --log releases --index 1 --size 2
qrdb vlog prove-consistency --log releases --size1 1 --size2 2
qrdb vlog sign-head --log releases
qrdb vlog rotate-key --log releases --signing-key-type ecdsa-p256-sha256
qrdb vlog list
```

A log in a barrier-enabled database is replicated with the tenant's other
logs, each entry and signing key encrypted under the database's key before it
leaves the node: it is refused while the database is sealed, served unchanged
once it is unsealed, and removed when the database is dropped. Proofs and
checkpoints commit to the plaintext entries, so they verify as for any log.

`--origin` is required on every log and becomes the checkpoint's first line;
`--signing-key-type` gives the log a head-signing key (`ed25519` or
`ecdsa-p256-sha256`), and a log without one cannot sign heads. The proofs print
as hex hashes, or as `sdk/go/transport/vlogwire` JSON with `--output json`; check them
with any RFC 9162 verifier against the root `vlog head` prints. Signing a head
needs `vlog:sign_head`, an Operator permission an Admin does not hold.

**A head is signed once per tree size.** `qrdb vlog sign-head` on a log whose
current size already has a checkpoint is refused ("a checkpoint for tree size
N already exists"; `*vlog.CheckpointExistsError` to an SDK caller): append an
entry first. `qrdb vlog head` shows the latest
checkpoint and the size it signs.

**Expire old entry bodies.** On a log created with `--allow-expire-bodies`,
`qrdb vlog expire --log releases --cutoff 1000` drops the bodies of the
entries before index 1000. Their hashes stay, so every head and proof is still
valid; `vlog get` shows those entries as `(expired)`. A log created without the
flag refuses it ("does not allow expiring entry bodies";
`*vlog.ExpireNotAllowedError` to an SDK caller), and creating a log that
already exists is refused with `*vlog.LogExistsError`. Every SDK transport
returns these typed errors; [api.md](api.md), "Verifiable logs", lists their
wire reasons.

## Upgrading a cluster that holds raft databases

A cluster whose raft-backed databases were created with per-node shard IDs
cannot be upgraded in place to a release with cluster-wide shard IDs: two
databases may share one ID, and the cluster-wide issuer cannot tell which IDs
are taken. Build a new cluster on the new release and move the data across. A
cluster with no raft-backed databases upgrades as usual.

During a rolling upgrade, and on a new cluster until every node has joined
with the new release, creating a raft-backed database is refused with
`503 Service Unavailable` (`UNAVAILABLE`): the cluster feature
`cluster-shard-ids` is not active yet. Retry once every node runs the new
release.

## Upgrading a node whose databases predate the catalog

Releases before the database catalog (v0.51 through v0.58.1) recorded each
database in a `meta.json` file in the database's directory under the node's
data directory. From v0.58.2 a node reads the replicated catalog alone and
never that file, so a node whose data directory still holds one refuses to
start with `database.UnmigratedDatabasesError` rather than start with those
databases missing from every listing. The error reads:

```text
database: <n> database record(s) predate the catalog and are not read by this version (first: "<path>"); recreate those databases and remove their directories
```

where `<n>` is how many `meta.json` files were found and `<path>` is the first
of them, in sorted order. The error value (`Records`) lists every path.

No data is migrated before v1: the catalog adopts nothing from an old data
directory, and no release converts a `meta.json` into a catalog entry. The
refusal stays until no `meta.json` is left where the node looks for one. Do
not delete anything until the new release serves your data again: the old
directories are your way back. To upgrade such a node:

1. **List what the old release holds.** With the old release still running,
   run `qrdb database list` and `qrdb database info <name>` and keep the
   output: each database's name, backend and settings (barrier, raft
   replicas, data directory). Nothing else records them once the node is on
   the new release.
2. **Stop every writer.** Stop the applications and jobs that write to the
   node before you export, so the export and the backup hold the last write.
3. **Export each database's key-value data with the old release.** `qrdb kv
   list` prints key names only, so read each value with `qrdb kv get` and
   write one JSON object per line, `{"key": ..., "value": ...}`. Run it on
   the node itself, over the default `unix` transport (the old client keeps
   each QUIC connection open after it exits, so a loop over `--transport
   quic` runs out of connections):

   ```bash
   qrdb --database <name> --output json kv list > <name>.keys.json
   jq -r '.[]' <name>.keys.json | while IFS= read -r key; do
     qrdb --database <name> --output json kv get "$key" |
       jq -c --arg key "$key" '{key: $key, value: .}'
   done > <name>.ndjson
   ```

   The export carries values as text: a value that is not valid UTF-8, or a
   key that holds a newline, does not come back as it was. Such a database
   keeps its data in the old directory (step 7) and the backup (step 5).
4. **Check that the export restores**, still on the old release: the line
   count of `<name>.ndjson` equals `jq length <name>.keys.json`, and the
   file loads into a scratch database (`qrdb database create <name>-check`,
   then the `batch import` of step 10 with `--database <name>-check`) whose
   `kv list` matches `<name>.keys.json`. Drop the scratch database
   afterwards (`qrdb database drop <name>-check`).

   This export restores **raw key-value data only**: `batch import` writes
   to the raw KV keyspace and nothing else. The other data models need
   their own copy:

   - **Collections**: list them with `qrdb collection list`, read each one
     out with `qrdb --output json collection doc list <collection>`, and
     after step 9 recreate it with `qrdb collection create` and insert its
     documents with `qrdb collection doc insert <collection>`.
   - **SQL**: read each table's schema and rows out with `qrdb sql query`,
     and after step 9 recreate the tables and insert the rows on the new
     release.
   - **Anything else** (indexes, time series, vector and other stores):
     there is no export command. Note what each holds, keep the backup
     (step 5) and the old directory (step 7), and rebuild it from its source
     on the new release.
5. **On a raft cluster, take a durable backup and verify it.** In v0.58.1 a
   backup is kept on disk only when `qrdbd` runs with `--backup-dir <dir>`;
   without it the backup is held in memory and is gone when the node stops
   in step 6. `--destination` is a label recorded with the backup, not where
   it is written. If the node runs without `--backup-dir`, restart it with
   one first. Then:

   ```bash
   qrdb backup create --destination <label> --encryption-key-file <key-file-name>
   qrdb backup verify <id>
   ```

   where `<key-file-name>` is a bare file name inside the server's key
   directory and `<id>` is the `ID` that `backup create` prints. Go on only
   when `backup verify` passes. The backup holds shard snapshots alone, not
   the databases' records: keep the step 1 output and the `meta.json` files
   (step 7 keeps them). It restores shards by shard ID, and a recreated
   database is given a new one, so it is the copy to return to the old
   release with, not the way to load the new databases.
6. **Stop the node** (`qrdbd`).
7. **Find every blocking directory and move it aside.** The error names only
   the first `meta.json`; list them all. Startup looks at two depths under
   `<data-dir>/databases/`: `<name>/meta.json` for a system-tenant database
   and `tenants.d/<tenant>/<name>/meta.json` for any other tenant's, where
   `<tenant>` is the hex SHA-256 digest of the tenant ID
   (`printf '%s' '<tenant-id>' | sha256sum`):

   ```bash
   find <data-dir>/databases -mindepth 2 -maxdepth 2 -name meta.json ! -path '*/tenants.d/meta.json'
   find <data-dir>/databases/tenants.d -mindepth 3 -maxdepth 3 -name meta.json
   ```

   For each path, move the directory that holds it out of
   `<data-dir>/databases/` (to a directory outside the data directory, for
   example `<data-dir>.pre-catalog/`, keeping the relative path so you can
   put it back). Do not delete it. Move only those directories: the node's
   own store and the rest of the data directory stay. Run both commands
   again: they print nothing when the node can start.
8. **Start the node on the new release** (`qrdbd start`, with the same
   `--backup-dir`).
9. **Recreate the databases** with `qrdb database create <name>` and the
   settings you kept in step 1 (`--backend`, `--data-dir`, `--replicas`,
   `--barrier-enabled`, ...). A tenant's database is created by a user of that
   tenant.
10. **Load the data** you exported in step 3 into each recreated database:

    ```bash
    qrdb --database <name> batch import --file <name>.ndjson --format ndjson \
      --key-field key --value-mode field --value-field value
    ```

    (`--transactional` for an all-or-nothing load; one import takes at most
    1,000,000 lines, so split a larger export with `split -l 1000000`). Then
    load the collections and SQL tables you exported in step 4.
11. **Confirm the recovery, then clean up.** Check each database against the
    export (`qrdb --database <name> --output json kv list` against
    `<name>.keys.json`) and against your applications. Keep the moved
    directories, the exports and the backup until you are satisfied; only
    then delete them.

## Upgrading a standalone node: `storage.backend` picks its store

A standalone node's own store (the one that holds the system tenant's catalog,
users and the default data) is chosen by `storage.backend` in the node's
configuration, `pebble` when it is empty. The first `databases:` entry's
`backend` no longer chooses it. A configuration that named its store only
there, for example `databases: [{name: default, backend: file}]` with no
`storage:` section, now opens `pebble`.

Before you upgrade, add the backend the node runs on:

```yaml
storage:
  backend: "file"   # the backend this node's data directory holds
```

A node does not open a fresh store over an existing one: if its data
directory holds a store of another backend, it refuses to start with
`StoreBackendMismatchError`, naming the directory, the backend it found and the
one configured, and leaves the store untouched. Set `storage.backend` to the
backend it found and start again. A `databases:` entry with `backend: raft` is
refused on a standalone node.

The refusal looks only at the node store roots under the data directory
(`pebble`, `file`, `objstore-lsm` and `objstore`). An objstore node keeps its
write-ahead log and manifest under `objstore-lsm/` in the data directory even
when its bucket is remote or at an explicit path outside it, so while that
local state is there a switch to `pebble` is refused. Only when the
`objstore-lsm/` and `objstore/` roots are absent or empty (a new data
directory, or one cleared by hand) is such a bucket not seen: if the
configuration no longer names it, the node opens a fresh `pebble` store with
no mismatch error. Before you upgrade an objstore node, keep its
`storage.objstore` provider, bucket and path settings as well as
`storage.backend`.

## Troubleshooting

**The node refuses to start with `StoreBackendMismatchError`.** Its data
directory holds a store of another backend than `storage.backend`. Set
`storage.backend` to the backend the error says it found (see "Upgrading a
standalone node" above). Nothing was created or changed.

**The node refuses to start with `UnmigratedDatabasesError`.** Its data
directory holds databases written before the catalog (v0.51 through
v0.58.1), which this release does not read or migrate. Export their data with
the old release, remove the directories the error lists and recreate the
databases (see "Upgrading a node whose databases predate the catalog" above).

**`--barrier-enabled` was rejected.** The database would be served from a store
the barrier does not wrap, and the error names it: the shared default store,
its Raft group, or its tenant's own store. Only an operator can create one, on
a non-raft backend with `--data-dir` (see "Give a database its own encryption
key" above). A volume- or raft-isolated tenant's databases are already
encrypted by the tenant's barrier.

**`qrdb database drop` failed and the database is still there.** That is the
intended behaviour: a drop that cannot reclaim the database's data does not
report success and does not remove anything. Fix what it reported — most often
a store or a per-tenant volume that is unreachable, or a sealed barrier — and
run the same command again.

**A write failed with "database is being dropped".** The database was dropped
while the write was on its way, and the write was refused so it could not
reappear in the dropped database. Nothing was stored. If you meant to keep
writing, create the database again.

**A request failed with "is held by node ..., which did not serve the
request".** The database is not replicated. The node named in the message holds
it, and that node did not answer. Bring that node back, or send the request to
it directly. Nothing was written on the node you asked. A PostgreSQL or MySQL
client connected to another node gets a "not a replica" refusal instead,
because those protocols do not forward. Connect to the owner.

**`qrdb database drop` refused the `system` database.** The default database
holds the bootstrap records every request falls back to and cannot be
dropped.

**`qrdb database drop` says a drop is already in progress.** Another drop of
the same database has not finished. Wait for it rather than re-running; only
one of them can succeed.

**`qrdb database scale` says the database is not a distributed dedicated-raft
database.** Scaling works only on a `--backend raft` database created with
`--cluster-mode distributed`; any other database has no replicas to change.

**A lease or lock call, or a transaction naming a lease or comparing a
revision, is refused as "unsupported".** The database lives on a dedicated
non-raft store, which has no lease service. Use a database on the default
store; see [../run-modes/user.md](../run-modes/user.md).

**"database not found" on a data-plane call.** Databases are never created
implicitly, so a typo in `--database` is an error rather than a new, empty
database you would not notice until later.

**`qrdb vlog append` (or `sign-head`, `expire`) says the log was not found.**
Logs are never created implicitly, as databases are not: create it with
`qrdb vlog create`, and check `--database`, since each database has its own
logs.

**`qrdb vlog` says the barrier is sealed.** A barrier-isolated tenant's logs
are kept under the tenant's own barrier; while that barrier is sealed every
`qrdb vlog` command is refused. Unseal it, then retry.

**`qrdb vlog` says the barrier-sealed store is not reachable on this node.**
The node has neither a barrier-sealed group nor a standalone barrier store for
the tenant. The server answers `503 Service Unavailable` (`UNAVAILABLE`).
A barrier tenant's audit trail is not in its barrier: it stays on the system
shard.

**A `qrdb kv` call is refused as reserved for the verifiable log.** The
verifiable log's keyspace is reserved in every database, a barrier-enabled one
too: its logs are kept, sealed under the database's key, in the group its
tenant resolves to (on a standalone node, the node's local store), never in
the database's own store, and only `qrdb vlog` reads and writes them (`ReservedKeyError`,
`400 Bad Request`, `INVALID_ARGUMENT`). Use another key. Dropping a database
removes its logs, so one created again under the name starts with none.

**`qrdb vlog --database <db>` says the database is sealed.** The database's
barrier is sealed (`BarrierSealedError`, `503 Service Unavailable`,
`UNAVAILABLE`), and so is every log in it. Unseal it with
`qrdb database unseal <db> --secret ...`, then retry: the log is unchanged.

**`qrdb vlog --database <db>` says a per-database barrier would not protect
the database.** The database is a `raft` database carrying a barrier record
from an earlier release (`BarrierOffDataPathError`, classed
`Unprocessable`): its data is served from its Raft group, not from a store the barrier
wraps, so its log is refused rather than kept outside the barrier. Keep the
log in a non-`raft` database created with `--barrier-enabled` and a
`--data-dir` of its own.

**A log is still there, or cannot be read, after a database was dropped and
created again.** A barrier database's logs live in its parent group, not in
its `--data-dir`. The drop reclaims every log of the name in that group before
the name is released, so a database created again under the name starts with
none. A drop that cannot reclaim them is refused (`LogFeatureNotActiveError`,
`UNAVAILABLE`) and leaves the database in place: retry the drop once the
cluster feature is active on every replica.

**`qrdb database create --barrier-enabled` says the name already holds
verifiable logs.** Logs were created under the name before the database
existed (`DatabaseLogsExistError`, `FAILED_PRECONDITION`). They are stored
without the barrier, and a barrier-enabled database cannot adopt them. Create
the barrier database under another name.

**`qrdb vlog` is an unknown command.** The client was built without verifiable
logs (`WITH_QRDB_VLOG=0`); a server built without them answers every vlog call
with `501 Not Implemented` (`UNIMPLEMENTED`).

**You want to change backend.** Not possible in place. Create a new
database with the shape you want and migrate the data — backup and restore
([../backup-restore/user.md](../backup-restore/user.md)) is the usual route.

**Coming change: `--backend raft` is refused.** You are on a standalone node,
which has no Raft groups. Use `pebble`, or run a cluster.

**Coming change: `--replicas` or `--cluster-mode` is refused.** Those apply to
`--backend raft` only, and any other backend refuses them rather than ignoring
them.

**Coming change: a barrier on a `memory` database is refused.** Nothing is
stored at rest, so there is nothing for it to protect.

**Everything in one database returns "unavailable" while others work.** That
database is sealed; every engine on every transport refuses it until it is
unsealed. `qrdb database barrier-status <name>` confirms it;
`qrdb database unseal <name> --secret ...` opens it.

**Creating a raft database failed with a permission error even though you can
create databases.** Raft-backed creation checks `databases:create_raft` on top
of `databases:create` — a dedicated Raft group is privileged provisioning.
