# Volume Pools — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.

A volume pool is a named place on disk where dedicated tenants live. You give a
pool a name once for the whole cluster. Each node then says, in its own
configuration, which of its directories or disks that name means on that node.
A `volume` or `raft` tenant is placed on one pool and lives at
`{that node's pool directory}/{tenant}` on every node that serves it.

## Before you start

- A cluster administrator identity in the `system` tenant.
- On every node that should serve the pool: a directory (or, with an encrypted
  provider, a block device) the qrdb daemon can write to, and that is not
  inside the node's data directory.

### First run on a new node

If the node is already initialised, skip to step 1. On a fresh node:

```bash
# Start the daemon. REST listens on 63002, gRPC on 63003, and the Raft
# bind is --listen (default 0.0.0.0:63001).
qrdbd start --mode standalone --data-dir ./data

# Make the administrator key and CSR locally.
qrdb ca csr --username admin --out ./admin

# Initialise the node (needs the PIN files, a barrier strategy and an admin CSR).
qrdb --server db.example.com:63003 init \
     --so-pin-file so.pin --user-pin-file user.pin \
     --barrier-strategy passphrase --passphrase '<passphrase>' \
     --admin-csr ./admin/csr.pem
```

The `qrdb` client defaults to the unix socket, which exists only when
`qrdbd` runs with `--enable-unix`. Otherwise pass `--server` with
`https://host:63002` (REST) or `host:63003` (gRPC). See the first-boot guide
for the full sequence.

## 1. Create the pool

```bash
qrdb volume-pool create fast --description "NVMe tier"
```

The pool exists but is not served anywhere yet.

## 2. Map it on each node

On each node, add the pool to the daemon configuration with that node's own
directory, then restart the daemon:

```yaml
storage:
  volume_pools:
    - name: fast
      path: /srv/qrdb/fast
```

The directory can differ from node to node. That is the point: the cluster
records only the name. The path must be absolute and unique, pool paths must
not overlap, and a pool path must not be inside (or contain) the node's data
directory.

Then check that every node reports the pool ready:

```bash
qrdb volume-pool get fast
```

## 3. Entitle tenants to the pool

A tenant can be placed only on pools it is entitled to. The first pool listed is
its default:

```bash
qrdb tenant set-entitlement acme --isolation-modes prefix,volume \
     --allow-volume-storage --allowed-volume-pools fast,bulk
```

`set-entitlement` and `update-quotas` replace the tenant's whole record. Any
flag you leave out is reset, so pass every flag you want to keep each time
you run them.

A tenant's storage quota is the space it reserves on its pool (here 200 GiB):

```bash
qrdb tenant update-quotas acme --max-storage-bytes 214748364800
```

## 4. Create tenants on the pool

```bash
qrdb tenant create --id acme --name "Acme" --isolation-type volume --pool fast \
     --admin-username acme-admin --admin-csr acme-admin.csr
```

`--id`, `--name` and `--admin-username` are required, and so is one of
`--admin-csr` or `--admin-cert`. Make a CSR with
`qrdb ca csr --username acme-admin --out <dir>`.

If the pool cannot fit the tenant's reservation, the create is refused and
nothing is created. Raise the pool's capacity or choose another pool.

## Everyday tasks

- **See every pool at a glance:** `qrdb volume-pool list`.
- **See which tenants are on a pool:** `qrdb volume-pool tenants fast`.
- **Grow a pool:** grow the disk on every node, then, if you set a capacity by
  hand, `qrdb volume-pool update fast --capacity 3TiB`.
- **Move a tenant to another pool:** entitle it to the pool, then
  `qrdb volume-pool move-tenant acme --to bulk`. The move copies the
  tenant's data node by node in the background; follow it with
  `qrdb volume-pool get-move acme` (it answers not found once the move has
  ended), and stop it before its cut over with
  `qrdb volume-pool cancel-move acme`. A move from an encrypted pool to an
  unencrypted one drops the tenant's at-rest encryption below its own
  barrier, so it runs only when you ask for it with
  `--allow-unencrypted-destination` (for example to leave an encrypted pool
  you are retiring). The drop is always audited
  (`volume_pool.move_encryption_drop`) before the move starts, and the move
  is refused when that record cannot be written or the server has no audit
  sink; the move then shows `Encryption: dropped`.
  While a tenant moves, the cluster adds no replica of it: a scale-up or
  rebalance that would place one is refused ("failed precondition", the
  tenant is moving) until the move ends or is cancelled. Run it again
  afterwards.
- **Retire a pool:** move or delete its tenants, then
  `qrdb volume-pool delete fast`. Remove the mapping from each node's
  configuration afterwards.

## Encrypted pools

When your deployment includes go-xkms, it can provide an encrypted pool
provider (`luks2`):

```bash
qrdb volume-pool create vault --provider luks2
```

Each node maps the pool to a block device. The device unlocks automatically
whenever that node unseals, using a key your qrdb cluster derives from its
own unseal state -- nothing you manage separately, and nothing persisted
anywhere. A sealed node cannot unlock its encrypted pools; that is by
design, not a bug to work around. If your deployment also configures a
hardware key backend (TPM, HSM or cloud KMS) in go-xkms, that backend is for
break-glass recovery, not routine unlock. Tenant data is still encrypted
with the tenant's own key on top of this.

## If a node's volume pool can't open

By default, `qrdbd start` fails outright -- and the node does not start at
all -- if any pool it maps in `storage.volume_pools` can't be opened (a
missing directory, an absent device, an unregistered provider). The error
names every pool it couldn't open and why, so you fix the mount and retry:

```bash
qrdbd start --config qrdbd.yaml
# volume: 1 volume pool(s) failed to open at boot (pass
# --allow-degraded-volume-boot to start anyway, serving every volume and
# database this node can): "fast" (provider "dir"): volume: dir provider
# could not open pool "fast": stat /mnt/nvme-a: no such file or directory;
```

If you'd rather bring the node up serving everything it CAN while that one
mount is fixed -- for example, during a maintenance window on one disk --
pass `--allow-degraded-volume-boot` (or set `storage.allow_degraded_volume_boot:
true` in the node's config). The node starts, the failed pool's tenants are
refused on this node only (other nodes may still serve them), and the skip
is never silent: it's an ERROR in this node's log, visible in
`qrdb volume-pool get <pool>`, and exported as the
`qrdb_volume_pool_ready` metric. Once the mount is fixed, restart the node
without the flag to go back to the stricter default.

## Troubleshooting

| You see | Meaning | Do |
|---|---|---|
| `qrdbd start` fails immediately naming a pool | the default: a configured volume pool could not be opened | fix the mount/device, or pass `--allow-degraded-volume-boot` to start anyway (see above) |
| a node `unavailable` | the node mapped the pool but could not open it: missing directory, not writable, device absent | fix the directory or device; the node reports again within seconds |
| a node `locked` | an encrypted pool's device is locked because that node is sealed, or its unlock failed at the last unseal | unseal (or re-unseal) the node; if it stays locked after that, check the provider's detail text for the underlying device error |
| `volume-pool get` shows a node as `no report`, or no row for it | the node is down or partitioned, its configuration does not map the pool, or it is a standalone node on the `file` or `objstore` backend, which never reports | bring the node back, or add the mapping and restart it |
| a tenant listed `Refused: pool_unavailable` | the node you asked cannot open the tenant's pool | look at the pool's per-node health; other nodes may still serve the tenant |
| `create` refused with "resource exhausted" | the pool's capacity is reserved | raise capacity, use another pool, or lower the tenant's storage quota |
| `create` refused with "permission denied … volume_pool" | the tenant is not entitled to the pool | add the pool to its entitlements |
| `volume-pool delete` refused | tenants are still assigned | move or delete them first |
| `move-tenant` refused with "permission denied … volume_pool" | the tenant is not entitled to the destination pool | add the pool to its entitlements |
| `move-tenant` refused with "failed precondition" | a move is already journalled for the tenant, the tenant is not `volume` or `raft`, or the move goes from an encrypted pool to an unencrypted one without `--allow-unencrypted-destination` (or with it, on a server with no audit sink) | wait for or cancel the running move; for an encrypted to unencrypted move, add `--allow-unencrypted-destination` if dropping encryption is intended, on a server with an audit sink |
| `get-move` or `cancel-move` answers not found | no move is journalled: none was started, or it has ended | check the tenant's pool with `tenant get` |
| `cancel-move` refused with "cannot cancel" | the move is past its cut over | let it finish |
| move stays `aborting` after `cancel-move` | the destination could not be read back; the source is kept | fix the destination pool's storage; the abort step retries |
| `get-move` shows a step error and rising attempts | a node's copy step keeps failing; after its attempts the move aborts back to the source pool | read the error, fix the node or pool, then start the move again |
